"""Real Store admissions; expected prefixes are planted bytes, never reader output."""
import hashlib
import json
from pathlib import Path
import sqlite3
import threading
import time

import pytest

from lattice import snapshot
from lattice import snapshot_capture as online
from lattice.canonical import canonical_bytes
from lattice.contracts import DraftCreate, RunProcessIdentityV2
from lattice.execution.provider_evidence import initial_membership, channel_declarations
from lattice.observations import ObservationStore
from test_durable_runs import _declaration, _start
from test_snapshot_online import rewrite_stream


def provider(env, *, label='one', empty=False):
    store = env['store']
    draft = store.create_draft(DraftCreate(project_id=env['project']['project_id'], role_session_id=env['session']['role_session_id'], prompt='fixture ' + label, route=env['route']))
    inv = env['lattice'].seal(draft['draft_id'])
    attempt = store.create_attempt(inv['invocation_id'], 'fixture-' + label, 'synthetic-boot', int(time.time()) + 600)
    store.mark_attempt_running(attempt['attempt_id'])
    root = env['config'].data_root / 'model-runs' / ('journal-' + label)
    root.mkdir(parents=True)
    channels = channel_declarations(root, 'openai', {'trace': root / 'trace'}, has_input=True)
    prompt = b'fixture prompt'
    request = {'invocation_id': root.name, 'prompt': 'prompt.txt', 'prompt_sha256': hashlib.sha256(prompt).hexdigest(), 'provider_prompt': None, 'provider_prompt_sha256': None, 'system_prompt': None, 'system_prompt_sha256': None, 'metadata': {'evidence_channels': channels}}
    request_raw = json.dumps(request).encode()
    controls = {'request.json': request_raw, 'start.json': json.dumps({'invocation_id': root.name}).encode(), 'prompt.txt': prompt, 'checkpoint.json': json.dumps({'run_id': root.name, 'request_sha256': hashlib.sha256(request_raw).hexdigest()}).encode()}
    for name, raw in controls.items(): (root / name).write_bytes(raw)
    membership = initial_membership(root, store.blobs)
    store.record_event(project_id=env['project']['project_id'], event_type='attempt.journal', subject_type='attempt', subject_id=attempt['attempt_id'], payload={'invocation_id': inv['invocation_id'], **membership})
    expected = {'stdout': b'', 'stderr': b'', 'stdin': b'', 'sidecar:trace': b''}
    if not empty:
        expected.update(stdout=b'{"accepted":"first"}\npartial', stdin=b'local attempted input', **{'sidecar:trace': b'sidecar prefix'})
        obs = ObservationStore(store)
        obs.append(attempt['attempt_id'], 'stdout', expected['stdout'], index=False)
        obs.admit_input(attempt['attempt_id'], 0, expected['stdin'])
        obs.append(attempt['attempt_id'], 'sidecar:trace', expected['sidecar:trace'], source={'device': 7, 'inode': 42}, index=False)
    # A contradictory raw journal must never supply the accepted projection.
    (root / 'stdout.log').write_bytes(b'{"accepted":"FALSE"}\nRAW TAIL')
    (root / 'stderr.log').write_bytes(b'future unadmitted diagnostic')
    return attempt, root, expected, controls


def durable(env, *, label='active-snapshot', empty=False):
    store = env['store']
    run = store.declare_run(_declaration(env, operation_key=label))
    store.admit_run(run['run_id'])
    attempt = store.start_run_attempt(run['run_id'], _start(label))
    root = env['config'].data_root / 'durable-runs' / run['run_id'] / attempt['attempt_id']
    root.mkdir(parents=True)
    environment = b'{}'
    identity = RunProcessIdentityV2(run_id=run['run_id'], attempt_id=attempt['attempt_id'], pid=424242, process_group_id=424242, nonce='a'*64, lock_path=str(root / 'process.lock'), record_path=str(root / 'process.json'), target_environment_path=str(root / 'target-environment.json'), target_environment_sha256=hashlib.sha256(environment).hexdigest(), launcher_environment_sha256='b'*64)
    controls = {'launch.json': canonical_bytes({'contract_version': 'LocalRunLaunchReceipt/1.0', 'run_id': run['run_id'], 'attempt_id': attempt['attempt_id'], 'attempt_number': attempt['attempt_number'], 'started_at': attempt['started_at'], 'binding': attempt['executor_binding'], 'checkpoint_artifact_id': attempt['checkpoint_artifact_id']}), 'unit-plan.json': canonical_bytes({'contract_version': 'RunUnitPlan/1.0', 'run_id': run['run_id'], 'attempt_id': attempt['attempt_id'], 'remaining_unit_keys': ['one','two','three']}), 'target-environment.json': environment, 'process.json': canonical_bytes(identity.model_dump(mode='json'))}
    receipts = []
    for name, raw in controls.items():
        (root / name).write_bytes(raw)
        digest = store.blobs.put(raw)
        receipts.append({'name': name, 'path': str(root / name), 'content_ref': 'lattice:blob/' + digest, 'byte_count': len(raw)})
    store.record_run_process(attempt['attempt_id'], identity, controls=receipts)
    if empty:
        for name in ('stdout.log', 'stderr.log', 'events.jsonl'): (root / name).write_bytes(b'unadmitted tail')
        return attempt, root, {'stdout': b'', 'stderr': b'', 'worker': b''}, controls
    worker = json.dumps({'contract_version': 'DurableRunWorkerEvent/1.0', 'sequence': 1, 'monotonic_ns': 123, 'event_type': 'unit_started', 'unit_key': 'one'}, sort_keys=True, separators=(',', ':')).encode() + b'\n'
    evidence = {'attempt_id': attempt['attempt_id'], 'content_ref': 'lattice:blob/' + store.blobs.put(worker), 'byte_count': len(worker), 'worker_sequence': 1, 'raw_offset': 15}
    store.start_run_unit(run['run_id'], attempt['attempt_id'], 'one', evidence=evidence)
    stdout = b'accepted durable stdout'
    store.record_run_stream_chunk(attempt['attempt_id'], 'stdout', 0, {'content_ref': 'lattice:blob/' + store.blobs.put(stdout), 'byte_count': len(stdout)})
    (root / 'events.jsonl').write_bytes(b'unadmitted bad\n' + worker + b'unadmitted suffix\n')
    (root / 'stdout.log').write_bytes(stdout + b'future suffix')
    (root / 'stderr.log').write_bytes(b'future stderr')
    return attempt, root, {'stdout': stdout, 'stderr': b'', 'worker': worker}, controls


def rows(final):
    return [json.loads(line) for line in (final / online.ADMISSIONS).read_bytes().splitlines()]


@pytest.mark.oracle
def test_real_active_provider_and_durable_prefixes_empty_channels_controls_and_detachment(lattice_env):
    env = lattice_env
    attempts = [provider(env), provider(env, label='two', empty=True), durable(env), durable(env, label='empty-durable', empty=True)]
    ceiling = env['store'].latest_event_seq()
    final = snapshot.create_online_snapshot(env['config'].data_root, reason='active-fixture')
    admitted = rows(final)
    assert admitted[0]['through_seq'] == ceiling
    assert admitted[0]['native_continuation_qualified'] is False
    for attempt, root, expected, controls in attempts:
        actual = [row for row in admitted if row.get('id') == attempt['attempt_id']]
        summaries = {row['channel']: row for row in actual if row['kind'] == 'channel'}
        assert set(summaries) == set(expected)
        for channel, raw in expected.items():
            descriptor = summaries[channel]['projection']
            assert summaries[channel]['admitted_bytes'] == len(raw)
            assert (final / descriptor['path']).read_bytes() == raw
            assert descriptor['sha256'] == hashlib.sha256(raw).hexdigest()
        for row in actual:
            if row['kind'] == 'control':
                assert (final / row['projection']['path']).read_bytes() == controls[row['name']]
        for name, raw in controls.items():
            assert (root / name).read_bytes() == raw
    assert env['store'].get_attempt(attempts[0][0]['attempt_id'])['state'] == 'running'
    assert env['store'].get_run_attempt(attempts[-1][0]['attempt_id'])['state'] == 'running'
    boundary = next(row for row in admitted if row['kind'] == 'attempt-boundary' and row['id'] == attempts[2][0]['attempt_id'])
    assert boundary['worker_event_count'] == 1 and boundary['stream_prefixes'] == {'stdout': 23, 'stderr': 0, 'worker': len(attempts[2][2]['worker'])}
    destination = env['config'].data_root.parent / 'restored'
    snapshot.restore_snapshot(final, destination)
    from lattice.historical_restore import check_boundary
    assert check_boundary(destination)['body']['through_seq'] == ceiling


@pytest.mark.oracle
@pytest.mark.parametrize('mutation', ['omit', 'substitute', 'empty_channel', 'extra'])
def test_rebound_active_prefix_mutations_rejected(lattice_env, mutation):
    env = lattice_env
    attempt, _, _, _ = provider(env)
    final = snapshot.create_online_snapshot(env['config'].data_root, reason='mutation')
    admitted = rows(final)
    if mutation == 'omit':
        admitted = [r for r in admitted if not (r['kind'] == 'chunk' and r['channel'] == 'stdout')]
    elif mutation == 'empty_channel':
        admitted = [r for r in admitted if not (r['kind'] == 'channel' and r['channel'] == 'stderr')]
    elif mutation == 'substitute':
        next(r for r in admitted if r['kind'] == 'chunk')['receipt']['content_ref'] = 'lattice:blob/' + '0'*64
    else:
        admitted.append(admitted[-1])
    rewrite_stream(final, online.ADMISSIONS, admitted)
    with pytest.raises(OSError, match='admitted prefix membership'):
        snapshot.verify_snapshot(final, materialize_inventory=False)


@pytest.mark.oracle
@pytest.mark.parametrize('fault', ['missing_blob', 'corrupt_blob', 'gap', 'stream_identity', 'legacy_control'])
def test_required_admission_failure_specific_and_preserves_prior(lattice_env, fault):
    env = lattice_env
    root = env['config'].data_root
    prior = snapshot.create_online_snapshot(root, reason='before-active')
    prior_bytes = (prior / 'snapshot.json').read_bytes()
    attempt, _, _, _ = provider(env)
    if fault in {'missing_blob', 'corrupt_blob'}:
        raw = b'{"accepted":"first"}\npartial'
        path = env['store'].blobs.path_for(hashlib.sha256(raw).hexdigest())
        if fault == 'missing_blob': path.rename(root.parent / 'missing-blob-held')
        else: path.write_bytes(b'corrupt')
    else:
        with env['store'].transaction() as db:
            # Immutable ledger mutations are injected by replacing its trigger
            # in this synthetic fixture only; the production store is untouched.
            trigger_names = [r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name='events'")]
            for name in trigger_names: db.execute('DROP TRIGGER "' + name + '"')
            event_type = 'attempt.journal' if fault == 'legacy_control' else 'attempt.chunk'
            row = db.execute('SELECT seq,payload_json FROM events WHERE subject_id=? AND event_type=? ORDER BY seq LIMIT 1', (attempt['attempt_id'], event_type)).fetchone()
            value = json.loads(row[1])
            if fault == 'gap': value['offset'] = 1
            elif fault == 'stream_identity':
                value['stream_id'] = 'wrong-stream'
            else: value.pop('evidence_contract')
            db.execute('UPDATE events SET payload_json=? WHERE seq=?', (json.dumps(value), row[0]))
    with pytest.raises(OSError):
        snapshot.create_online_snapshot(root, reason='fault')
    assert (prior / 'snapshot.json').read_bytes() == prior_bytes


@pytest.mark.concurrency
@pytest.mark.oracle
def test_post_seal_admissions_and_raw_suffixes_do_not_mix_generations_and_writer_progress(lattice_env, monkeypatch):
    env = lattice_env
    attempt, raw_root, expected, _ = provider(env)
    original = online.Capture.census
    progress = []
    def after_seal(capture):
        for number in range(3):
            before = time.monotonic()
            ObservationStore(env['store']).append(attempt['attempt_id'], 'stdout', b'NEW ACCEPTED SUFFIX', index=False)
            progress.append(time.monotonic() - before)
        with (raw_root / 'stdout.log').open('ab') as out: out.write(b'NEW RAW SUFFIX')
        original(capture)
    monkeypatch.setattr(online.Capture, 'census', after_seal)
    final = snapshot.create_online_snapshot(env['config'].data_root, reason='concurrent')
    channel = next(r for r in rows(final) if r['kind'] == 'channel' and r['channel'] == 'stdout')
    assert (final / channel['projection']['path']).read_bytes() == expected['stdout']
    assert b'NEW RAW SUFFIX' in (final / 'model-runs' / raw_root.name / 'stdout.log').read_bytes()
    assert len(progress) == 3 and max(progress) < 5
    assert ObservationStore(env['store']).bytes(attempt['attempt_id'], 'stdout') == expected['stdout'] + b'NEW ACCEPTED SUFFIX'*3


@pytest.mark.oracle
def test_active_exact_resume_retains_seal_and_earlier_completed_batches(lattice_env, monkeypatch):
    env = lattice_env
    attempt, _, expected, _ = provider(env)
    original = online.copy_extent
    calls = 0
    def fail(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 3: raise InterruptedError('active fixture interruption')
        return original(*args, **kwargs)
    monkeypatch.setattr(online, 'copy_extent', fail)
    limits = online.CaptureLimits(checkpoint_files=1)
    with pytest.raises(InterruptedError): snapshot.create_online_snapshot(env['config'].data_root, reason='resume', limits=limits)
    work = next((env['config'].data_root / 'backups').glob('*.work'))
    staging = work.with_name(work.name[:-5])
    with sqlite3.connect(work / 'state.sqlite3') as db:
        units = db.execute('SELECT path,sha256,byte_count,completed_at FROM files WHERE completed_at IS NOT NULL').fetchall()
    assert len(units) == 2
    sealed = (staging / 'lattice.sqlite3').read_bytes()
    ObservationStore(env['store']).append(attempt['attempt_id'], 'stdout', b'later admitted suffix', index=False)
    monkeypatch.setattr(online, 'copy_extent', original)
    final = snapshot.create_online_snapshot(env['config'].data_root, reason='resume', limits=limits, resume=staging)
    assert (final / 'lattice.sqlite3').read_bytes() == sealed
    with sqlite3.connect(work / 'state.sqlite3') as db:
        for unit in units:
            assert db.execute('SELECT path,sha256,byte_count,completed_at FROM files WHERE path=?', (unit[0],)).fetchone() == unit
    channel = next(r for r in rows(final) if r['kind'] == 'channel' and r['channel'] == 'stdout')
    assert (final / channel['projection']['path']).read_bytes() == expected['stdout']


@pytest.mark.oracle
def test_pending_request_import_and_worker_terminal_boundaries(lattice_env):
    from lattice.conversations import ConversationStore
    from lattice.conversation_contracts import ConversationCreate, ConversationSend
    env = lattice_env
    store = env['store']
    cs = ConversationStore(store)
    created = cs.create(ConversationCreate(project_id=env['project']['project_id'], title='Pending fixture', owning_task_ref='task:backup-oracle', route=env['route'], idempotency_key='snapshot-pending-create'))
    receipt = cs.send(created['conversation_id'], ConversationSend(expected_revision=1, idempotency_key='snapshot-pending-send', prompt='Exact pending request \u03bb'))
    imported = store.claim_conversation_import(project_id=env['project']['project_id'], conversation_id='import-fixture', provider='fixture', transcript_sha256=hashlib.sha256(b'transcript').hexdigest(), refs_sha256=hashlib.sha256(b'refs').hexdigest(), boot_id='fixture')
    attempt, _, _, _ = durable(env)
    terminal = json.dumps({'contract_version': 'DurableRunWorkerEvent/1.0', 'sequence': 2, 'monotonic_ns': 124, 'event_type': 'run_failed', 'failure_kind': 'fixture-terminal', 'error_text': None}, sort_keys=True, separators=(',', ':')).encode() + b'\n'
    terminal_ref = 'lattice:blob/' + store.blobs.put(terminal)
    store.record_run_terminal_event(attempt['attempt_id'], {'attempt_id': attempt['attempt_id'], 'content_ref': terminal_ref, 'byte_count': len(terminal), 'worker_sequence': 2, 'raw_offset': 4096})
    with store._connect() as db:
        request = dict(db.execute('SELECT * FROM conversation_rounds WHERE round_id=?', (receipt['round_id'],)).fetchone())
    expected_row_hash = hashlib.sha256(json.dumps(request, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    final = snapshot.create_online_snapshot(env['config'].data_root, reason='pending')
    admitted = rows(final)
    pending = next(r for r in admitted if r['kind'] == 'state' and r['table'] == 'conversation_rounds' and r['key'] == {'round_id': receipt['round_id']})
    assert pending['row_sha256'] == expected_row_hash and pending['state'] == 'queued'
    assert any(r['kind'] == 'state' and r['table'] == 'conversation_imports' and r['key'] == {'import_id': imported['import_id']} for r in admitted)
    boundary = next(r for r in admitted if r['kind'] == 'attempt-boundary')
    assert boundary['worker_event_count'] == 2 and boundary['terminal_event_ref'] == terminal_ref
    assert boundary['terminal_event_type'] == 'run_failed'
    rewrite_stream(final, online.ADMISSIONS, [r for r in admitted if r != pending])
    with pytest.raises(OSError, match='admitted prefix membership'):
        snapshot.verify_snapshot(final, materialize_inventory=False)


@pytest.mark.oracle
@pytest.mark.concurrency
def test_background_writer_progress_during_capture(lattice_env, monkeypatch, tmp_path):
    env = lattice_env
    attempt, raw_root, expected, _ = provider(env)
    ready, stop = threading.Event(), threading.Event()
    commits, errors = [], []
    def writer():
        try:
            while not stop.is_set():
                before = time.monotonic()
                ObservationStore(env['store']).append(attempt['attempt_id'], 'stdout', b'foreground suffix', index=False)
                commits.append(time.monotonic() - before)
                with (raw_root / 'stdout.log').open('ab') as stream: stream.write(b'append')
                ready.set()
                stop.wait(0.03)
        except BaseException as error:
            errors.append(repr(error))
            ready.set()
    original = online.Capture.census
    thread = threading.Thread(target=writer)
    def census(capture):
        thread.start()
        assert ready.wait(5) and not errors
        original(capture)
    monkeypatch.setattr(online.Capture, 'census', census)
    try:
        final = snapshot.create_online_snapshot(env['config'].data_root, reason='background')
    finally:
        stop.set()
        if thread.ident is not None: thread.join(5)
    assert not thread.is_alive() and not errors and len(commits) >= 2
    channel = next(r for r in rows(final) if r['kind'] == 'channel' and r['channel'] == 'stdout')
    assert (final / channel['projection']['path']).read_bytes() == expected['stdout']
    manifest = json.loads((final / 'snapshot.json').read_bytes())
    record = {'commits': len(commits), 'maximum_commit_seconds': max(commits), 'errors': errors, 'snapshot_id': manifest['generated_object']['artifact_id'], 'retained_fixture': str(final)}
    evidence = tmp_path
    (evidence / 'foreground-observation.json').write_text(json.dumps(record, indent=2) + '\n')


@pytest.mark.oracle
@pytest.mark.parametrize('fault', ['worker_sequence', 'worker_overlap', 'sidecar_source', 'missing_controls'])
def test_declared_admission_continuity_faults(lattice_env, fault):
    env = lattice_env
    if fault == 'sidecar_source':
        attempt, _, _, _ = provider(env)
        ObservationStore(env['store']).append(attempt['attempt_id'], 'sidecar:trace', b'next prefix', source={'device': 7, 'inode': 42}, index=False)
        event_type = 'attempt.chunk'
    else:
        attempt, _, _, _ = durable(env)
        event_type = 'durable-run-attempt.process-bound' if fault == 'missing_controls' else 'durable-run-attempt.worker-admitted'
    with env['store'].transaction() as db:
        for name, in db.execute("SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name='events'").fetchall():
            db.execute('DROP TRIGGER "' + name + '"')
        row = db.execute('SELECT seq,payload_json FROM events WHERE subject_id=? AND event_type=? ORDER BY seq DESC LIMIT 1', (attempt['attempt_id'], event_type)).fetchone()
        value = json.loads(row[1])
        if fault == 'worker_sequence': value['worker_sequence'] = 2
        elif fault == 'worker_overlap': value['raw_offset'] = -1
        elif fault == 'sidecar_source': value['source']['inode'] = 43
        else: value['controls'] = None
        db.execute('UPDATE events SET payload_json=? WHERE seq=?', (json.dumps(value), row[0]))
    reason = 'source continuity' if fault == 'sidecar_source' else 'immutable controls' if fault == 'missing_controls' else 'sequence/offset continuity'
    with pytest.raises(OSError, match=reason):
        snapshot.create_online_snapshot(env['config'].data_root, reason='continuity-fault')


@pytest.mark.oracle
def test_admission_document_refused_before_decode_or_cas_open(tmp_path, monkeypatch):
    from lattice.snapshot_index import InventoryLimits, SnapshotResourceRefusal
    db = sqlite3.connect(':memory:')
    db.execute('CREATE TABLE events(seq INTEGER,event_type TEXT,subject_type TEXT,subject_id TEXT,payload_json TEXT)')
    db.execute('INSERT INTO events VALUES(1,?,?,?,?)', ('attempt.journal', 'attempt', 'a', '{"oversized":"' + 'x'*1024 + '"}'))
    def forbidden(*args): raise AssertionError('oversized bytes reached decoding/open')
    monkeypatch.setattr(online, 'strict_json_loads', forbidden)
    with pytest.raises(SnapshotResourceRefusal, match='document budget'):
        list(online._events(db, 'attempt', 'a', ('attempt.journal',), InventoryLimits(document_bytes=32)))
    db.close()
    monkeypatch.setattr(online.os, 'open', forbidden)
    with pytest.raises(SnapshotResourceRefusal, match='document budget'):
        online._cas(tmp_path, {'content_ref': 'lattice:blob/' + 'a'*64, 'byte_count': 1024}, InventoryLimits(document_bytes=32))


@pytest.mark.oracle
@pytest.mark.parametrize('fault', ['descriptor_omitted', 'projection_omitted', 'projection_substituted'])
def test_rebound_projection_and_descriptor_fail_closed(lattice_env, fault):
    env = lattice_env
    provider(env)
    final = snapshot.create_online_snapshot(env['config'].data_root, reason='projection-fault')
    manifest = json.loads((final / 'snapshot.json').read_bytes())
    if fault == 'descriptor_omitted':
        manifest['streams'].pop(online.ADMISSIONS)
        (final / 'snapshot.json').write_bytes(canonical_bytes(manifest))
        reason = 'declared admission stream missing'
    else:
        descriptor = next(r for r in rows(final) if r['kind'] == 'channel' and r['channel'] == 'stdout')['projection']
        path = final / descriptor['path']
        inventory = [json.loads(line) for line in (final / 'inventory.jsonl').read_bytes().splitlines()]
        if fault == 'projection_omitted':
            path.rename(final.parent / 'held-out-projection')
            inventory = [r for r in inventory if r['path'] != descriptor['path']]
        else:
            wrong = b'substituted accepted history'
            path.write_bytes(wrong)
            for r in inventory:
                if r['path'] == descriptor['path']:
                    r.update(sha256=hashlib.sha256(wrong).hexdigest(), byte_count=len(wrong))
        raw = b''.join(json.dumps(r, sort_keys=True, separators=(',', ':')).encode() + b'\n' for r in inventory)
        (final / 'inventory.jsonl').write_bytes(raw)
        manifest['inventory'].update(sha256=hashlib.sha256(raw).hexdigest(), byte_count=len(raw), item_count=len(inventory))
        manifest['generated_object']['sources'][1]['sha256'] = hashlib.sha256(raw).hexdigest()
        (final / 'snapshot.json').write_bytes(canonical_bytes(manifest))
        reason = 'canonical journal projection missing/corrupt'
    with pytest.raises(OSError, match=reason):
        snapshot.verify_snapshot(final, materialize_inventory=False)


def _rebind_durable_launch(store, attempt, controls, field):
    """Plant contradictory controls with valid CAS, payload and append hashes."""
    launch = json.loads(controls['launch.json'])
    replacements = {'binding': {'transport': 'substituted'},
                    'checkpoint_artifact_id': 'artifact-substituted',
                    'attempt_number': launch['attempt_number'] + 1,
                    'started_at': '2000-01-01T00:00:00Z',
                    'contract_version': 'LocalRunLaunchReceipt/999.0',
                    'extra': 'undeclared launch field'}
    launch[field] = replacements[field]
    raw = json.dumps(launch, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()
    digest = store.blobs.put(raw)
    with store.transaction() as db:
        # Disable only mutation guards in this isolated synthetic fixture, then
        # restore their exact definitions. Current attempt/ledger rows stay put.
        guards = db.execute("SELECT name,sql FROM sqlite_master WHERE type='trigger' AND tbl_name IN ('events','append_integrity') AND sql LIKE '%BEFORE UPDATE%'").fetchall()
        for name, _ in guards:
            db.execute('DROP TRIGGER "' + name.replace('"', '""') + '"')
        event = db.execute("SELECT seq,payload_json FROM events WHERE event_type='durable-run-attempt.process-bound' AND subject_id=?", (attempt['attempt_id'],)).fetchone()
        payload = json.loads(event[1])
        receipt = next(item for item in payload['controls'] if item['name'] == 'launch.json')
        receipt.update(content_ref='lattice:blob/' + digest, byte_count=len(raw))
        encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()
        db.execute('UPDATE events SET payload_json=?,payload_sha256=? WHERE seq=?', (encoded.decode(), hashlib.sha256(encoded).hexdigest(), event[0]))
        previous = '0' * 64
        sources = {'event': ('events', 'seq,event_id,project_id,event_type,subject_type,subject_id,payload_json,payload_sha256,occurred_at'),
                   'ledger-change': ('ledger_changes', 'seq,change_id,table_name,operation,primary_key_json,row_json,occurred_at')}
        for seq, stream, source_seq in db.execute('SELECT seq,stream,source_seq FROM append_integrity ORDER BY seq').fetchall():
            table, columns = sources[stream]
            source = list(db.execute(f'SELECT {columns} FROM {table} WHERE seq=?', (source_seq,)).fetchone())
            encoded = json.dumps([stream, previous, *source], ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()
            digest = hashlib.sha256(encoded).hexdigest()
            db.execute('UPDATE append_integrity SET prev_sha256=?,entry_sha256=? WHERE seq=?', (previous, digest, seq))
            previous = digest
        for _, definition in guards:
            db.execute(definition)
        store._verify_integrity_chain(db)
        store._verify_current_views_against_change_ledger(db)
    return launch, raw


@pytest.mark.oracle
@pytest.mark.parametrize('field', ['binding', 'checkpoint_artifact_id', 'attempt_number', 'started_at', 'contract_version', 'extra'])
def test_durable_launch_must_equal_sealed_immutable_attempt(lattice_env, field):
    env = lattice_env
    attempt, root, _, controls = durable(env, empty=True)
    original = env['store'].get_run_attempt(attempt['attempt_id'])
    _rebind_durable_launch(env['store'], attempt, controls, field)
    assert env['store'].get_run_attempt(attempt['attempt_id']) == original
    assert (root / 'launch.json').read_bytes() == controls['launch.json']
    with pytest.raises(OSError, match='durable launch control disagrees with sealed attempt'):
        snapshot.create_online_snapshot(env['config'].data_root, reason='launch-agreement')


@pytest.mark.oracle
@pytest.mark.parametrize('field', ['binding', 'checkpoint_artifact_id'])
def test_fully_rebound_snapshot_launch_contradiction_is_rejected(lattice_env, monkeypatch, field):
    env = lattice_env
    attempt, _, _, controls = durable(env, empty=True)
    launch, raw = _rebind_durable_launch(env['store'], attempt, controls, field)
    # Forge a completely rebound publication by substituting only the expected
    # launch oracle during construction. Verification below gets the real one.
    with monkeypatch.context() as forged:
        forged.setattr(online, '_expected_run_launch', lambda *args: launch, raising=False)
        final = snapshot.create_online_snapshot(env['config'].data_root, reason='fully-rebound-launch')
    control = next(row for row in rows(final) if row['kind'] == 'control' and row['name'] == 'launch.json')
    assert (final / control['projection']['path']).read_bytes() == raw
    with pytest.raises(OSError, match='durable launch control disagrees with sealed attempt'):
        snapshot.verify_snapshot(final, materialize_inventory=False)


@pytest.mark.oracle
def test_durable_initial_launch_and_plan_survive_admitted_unit_progress(lattice_env):
    from lattice.contracts import RunUnitResultV1
    env = lattice_env
    attempt, _, expected, controls = durable(env)
    output_sha256 = hashlib.sha256(b'completed-first-unit').hexdigest()
    frame = json.dumps({'contract_version': 'DurableRunWorkerEvent/1.0', 'sequence': 2,
                        'monotonic_ns': 124, 'event_type': 'unit_completed',
                        'unit_key': 'one', 'output_sha256': output_sha256},
                       sort_keys=True, separators=(',', ':')).encode() + b'\n'
    evidence = {'attempt_id': attempt['attempt_id'], 'content_ref': 'lattice:blob/' + env['store'].blobs.put(frame),
                'byte_count': len(frame), 'worker_sequence': 2, 'raw_offset': 15 + len(expected['worker'])}
    env['store'].finish_run_unit(attempt['run_id'], attempt['attempt_id'], 'one',
                                RunUnitResultV1(state='completed', output_sha256=output_sha256), evidence=evidence)
    with env['store']._connect() as db:
        unfinished = [row[0] for row in db.execute("SELECT unit_key FROM run_units WHERE run_id=? AND state<>'completed' ORDER BY ordinal", (attempt['run_id'],))]
    assert unfinished == ['two', 'three']
    assert json.loads(controls['unit-plan.json'])['remaining_unit_keys'] == ['one', 'two', 'three']
    final = snapshot.create_online_snapshot(env['config'].data_root, reason='launch-after-progress')
    snapshot.verify_snapshot(final, materialize_inventory=False)
    admitted = rows(final)
    for name in ('launch.json', 'unit-plan.json'):
        row = next(row for row in admitted if row['kind'] == 'control' and row['name'] == name)
        assert (final / row['projection']['path']).read_bytes() == controls[name]
    worker = next(row for row in admitted if row['kind'] == 'channel' and row['channel'] == 'worker')
    assert (final / worker['projection']['path']).read_bytes() == expected['worker'] + frame
    with sqlite3.connect(final / 'lattice.sqlite3') as db:
        assert db.execute("SELECT state,output_sha256 FROM run_units WHERE run_id=? AND unit_key='one'", (attempt['run_id'],)).fetchone() == ('completed', output_sha256)


@pytest.mark.oracle
@pytest.mark.parametrize('column', ['executor_binding_json', 'checkpoint_artifact_id', 'started_at'])
def test_launch_attempt_fields_admitted_before_python_allocation(monkeypatch, column):
    from lattice.snapshot_index import InventoryLimits, SnapshotResourceRefusal
    with sqlite3.connect(':memory:') as db:
        db.execute('CREATE TABLE run_attempts(attempt_id TEXT,attempt_number INTEGER,started_at TEXT,executor_binding_json TEXT,checkpoint_artifact_id TEXT)')
        db.execute("INSERT INTO run_attempts VALUES('a',1,'start','{}',NULL)")
        db.execute(f'UPDATE run_attempts SET {column}=?', ('x' * 1024,))
        def admitted_row(cursor, row):
            assert row[0] > 64 and row[1:] == (None, None, None, None)
            return row
        def forbidden_decode(raw):
            raise AssertionError('oversized attempt reached JSON decoding')
        db.row_factory = admitted_row
        monkeypatch.setattr(online, 'strict_json_loads', forbidden_decode)
        with pytest.raises(SnapshotResourceRefusal, match='durable launch attempt exceeds document budget'):
            online._expected_run_launch(db, 'run', 'a', InventoryLimits(document_bytes=64))


@pytest.mark.oracle
@pytest.mark.parametrize('boundary', ['nested-open', 'outer-after-projection'])
def test_active_admissions_writers_share_charge_and_refusal_preserves_generation(lattice_env, monkeypatch, boundary):
    import os
    from lattice.snapshot_index import JobResources, SnapshotResourceRefusal
    env = lattice_env
    attempt, _, expected, _ = provider(env)
    durable(env)
    raw = b'accepted continuation ' * 256
    obs = ObservationStore(env['store'])
    for _ in range(20):
        obs.append(attempt['attempt_id'], 'stdout', raw, index=False)
    expected['stdout'] += raw * 20
    root = env['config'].data_root
    config = online.CaptureLimits(checkpoint_files=1, max_spool_bytes=64 * 1024 * 1024)
    good = online.create_online_snapshot(root, reason='writer-oracle', limits=config)
    good_bytes = (good / 'snapshot.json').read_bytes()
    resources = JobResources(max_spool_bytes=config.max_spool_bytes)
    evidence = {}
    observed_capture = []
    append, finish, check = online._Projection.append, online._Projection.finish, online.Capture.check
    path_open = Path.open
    def unbuffered_admission(path, *args, **kwargs):
        # Expose allocated bytes at the exact nested boundary, independent of
        # Python's <=8KiB buffered tail; all input and admission logic is real.
        if path.name.startswith('admissions.jsonl.') and args == ('xb',):
            kwargs['buffering'] = 0
        return path_open(path, *args, **kwargs)
    monkeypatch.setattr(Path, 'open', unbuffered_admission)

    def charge(capture, projection=None):
        # The two writer identities come from open descriptors and filesystem
        # names independently of the production registration under examination.
        outer = next(capture.work.glob('admissions.jsonl.*'))
        paths = [outer] + ([projection.temporary] if projection else [])
        infos = [p.stat() for p in paths]
        assert all(info.st_size > 0 and info.st_nlink > 0 for info in infos)
        opened = {}
        with os.scandir('/dev/fd') as entries:
            for entry in entries:
                try:
                    info = os.fstat(int(entry.name))
                except (OSError, ValueError):
                    continue
                opened[(info.st_dev, info.st_ino)] = info.st_size
        assert all((info.st_dev, info.st_ino) in opened for info in infos)
        by_inode = {}
        for path in {*resources.paths, *paths}:
            if path.exists():
                info = path.stat()
                by_inode[(info.st_dev, info.st_ino)] = info
        logical = sum(info.st_size for info in by_inode.values())
        allocated = sum(info.st_blocks * 512 for info in by_inode.values())
        full = resources.retained_work_bytes + max(logical, allocated)
        # Each individual missing writer would escape this aggregate bound.
        omitted = []
        for info in infos:
            omitted.append(resources.retained_work_bytes + max(logical-info.st_size, allocated-info.st_blocks*512))
        budget = (full + max(omitted)) // 2
        assert max(omitted) < budget < full
        with sqlite3.connect(capture.work / 'state.sqlite3') as db:
            units = db.execute('SELECT path,sha256,byte_count,completed_at FROM files WHERE completed_at IS NOT NULL ORDER BY path').fetchall()
        assert units and capture.get('checkpoint')
        evidence.update(boundary=boundary, writer_sizes=[i.st_size for i in infos],
            writer_registered=[p in resources.paths for p in paths],
            full_charge=full, missing_writer_charge=omitted, budget=budget,
            work=str(capture.work), sealed=hashlib.sha256((capture.staging/'lattice.sqlite3').read_bytes()).hexdigest(),
            units=units, checkpoint=capture.get('checkpoint'), payload=capture.payload_bytes)
        observed_capture.append(capture)
        resources.max_spool_bytes = budget
        resources.poll(force=True)
        raise AssertionError('combined active writer allocation escaped the spool budget')

    def append_observed(self, value):
        append(self, value)
        if boundary == 'nested-open' and not evidence and self.capture and '/channels/' in self.path and self.size >= len(raw)*3:
            self.output.flush()
            charge(self.capture, self)

    def finish_observed(self):
        result = finish(self)
        if boundary == 'outer-after-projection' and self.capture and self.size >= len(raw)*3:
            observed_capture.append(self.capture)
        return result

    def check_observed(self, **kwargs):
        if boundary == 'outer-after-projection' and observed_capture and not evidence and self is observed_capture[0]:
            charge(self)
        return check(self, **kwargs)

    monkeypatch.setattr(online._Projection, 'append', append_observed)
    monkeypatch.setattr(online._Projection, 'finish', finish_observed)
    monkeypatch.setattr(online.Capture, 'check', check_observed)
    with pytest.raises(SnapshotResourceRefusal, match='known/anonymous spool'):
        online.create_online_snapshot(root, reason='writer-oracle', limits=config, resources=resources)
    assert evidence and resources.refused > 0
    assert (good/'snapshot.json').read_bytes() == good_bytes
    work = Path(evidence['work'])
    staging = work.with_name(work.name[:-5])
    assert hashlib.sha256((staging/'lattice.sqlite3').read_bytes()).hexdigest() == evidence['sealed']
    with sqlite3.connect(work/'state.sqlite3') as db:
        assert db.execute('SELECT path,sha256,byte_count,completed_at FROM files WHERE completed_at IS NOT NULL ORDER BY path').fetchall() == evidence['units']
    status = json.loads((work/'status.json').read_bytes())
    assert status['latest_durable_checkpoint'] == evidence['checkpoint']
    assert status['resources']['dropped_required'] == 0
    assert status['resources']['retained_work_file_bytes'] >= sum(evidence['writer_sizes'][:1])
    assert not resources.paths and resources.opened == resources.closed
    (root.parent/'writer-accounting.json').write_text(json.dumps(evidence, indent=2)+'\n')
    monkeypatch.undo()
    resumed = online.create_online_snapshot(root, reason='writer-oracle', limits=config, resume=staging)
    assert hashlib.sha256((resumed/'lattice.sqlite3').read_bytes()).hexdigest() == evidence['sealed']
    with sqlite3.connect(work/'state.sqlite3') as db:
        assert db.execute('SELECT path,sha256,byte_count,completed_at FROM files WHERE completed_at IS NOT NULL ORDER BY path').fetchall() == evidence['units']
    channel = next(r for r in rows(resumed) if r['kind']=='channel' and r['id']==attempt['attempt_id'] and r['channel']=='stdout')
    assert (resumed/channel['projection']['path']).read_bytes() == expected['stdout']
    assert (good/'snapshot.json').read_bytes() == good_bytes
