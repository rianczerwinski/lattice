"""Real Store admission and independently encoded worker frame size boundaries."""
import hashlib
import json

import pytest

from lattice import snapshot
from lattice.run_protocol import MAX_WORKER_EVENT_BYTES
from test_snapshot_active import durable, rows


def resource_body(size):
    event = {'contract_version': 'DurableRunWorkerEvent/1.0', 'sequence': 1,
             'monotonic_ns': 123, 'event_type': 'resource', 'metrics': {'padding': ''}}
    encode = lambda value: json.dumps(value, sort_keys=True, separators=(',', ':')).encode()
    event['metrics']['padding'] = 'x' * (size - len(encode(event)))
    raw = encode(event)
    assert len(raw) == size
    return event, raw


@pytest.mark.oracle
def test_exact_limit_resource_frame_admitted_and_captured(lattice_env):
    env = lattice_env
    attempt, _, _, _ = durable(env, empty=True)
    event, body = resource_body(MAX_WORKER_EVENT_BYTES)
    frame = body + b'\n'
    digest = hashlib.sha256(frame).hexdigest()
    assert env['store'].blobs.put(frame) == digest
    evidence = {'attempt_id': attempt['attempt_id'], 'content_ref': 'lattice:blob/' + digest,
                'byte_count': len(frame), 'worker_sequence': 1, 'raw_offset': 0}
    payload = {'metrics': event['metrics'], 'worker_sequence': 1, 'monotonic_ns': 123}
    env['store'].record_run_progress_event(attempt['attempt_id'], kind='resource', payload=payload, evidence=evidence)
    with env['store']._connect() as connection:
        admitted = json.loads(connection.execute("SELECT payload_json FROM events WHERE subject_id=? AND event_type='durable-run-attempt.worker-admitted'", (attempt['attempt_id'],)).fetchone()[0])
    assert admitted['byte_count'] == MAX_WORKER_EVENT_BYTES + 1
    assert admitted['content_ref'] == 'lattice:blob/' + digest
    final = snapshot.create_online_snapshot(env['config'].data_root, reason='exact-worker-frame')
    channel = next(row for row in rows(final) if row['kind'] == 'channel' and row['channel'] == 'worker')
    assert channel['admitted_bytes'] == len(frame)
    assert (final / channel['projection']['path']).read_bytes() == frame
    assert channel['projection']['sha256'] == digest
    snapshot.verify_snapshot(final, materialize_inventory=False)


@pytest.mark.oracle
def test_oversized_worker_body_refused_by_store_and_capture(lattice_env):
    env = lattice_env
    attempt, _, _, _ = durable(env, empty=True)
    event, body = resource_body(MAX_WORKER_EVENT_BYTES + 1)
    frame = body + b'\n'
    evidence = {'attempt_id': attempt['attempt_id'], 'content_ref': 'lattice:blob/' + env['store'].blobs.put(frame),
                'byte_count': len(frame), 'worker_sequence': 1, 'raw_offset': 0}
    payload = {'metrics': event['metrics'], 'worker_sequence': 1, 'monotonic_ns': 123}
    with pytest.raises(ValueError, match='byte limit'):
        env['store'].record_run_progress_event(attempt['attempt_id'], kind='resource', payload=payload, evidence=evidence)
    # Plant a malformed historical publication through the native event API.
    # Capture cannot assume every retained caller enforced today's protocol.
    env['store'].record_event(project_id=env['project']['project_id'],
                             event_type='durable-run-attempt.worker-admitted',
                             subject_type='durable-run-attempt', subject_id=attempt['attempt_id'],
                             payload={**evidence, 'contract_version': 'RunWorkerAdmission/1.0', 'event_type': 'resource'})
    with pytest.raises(OSError, match='byte count exceeds channel contract'):
        snapshot.create_online_snapshot(env['config'].data_root, reason='oversized-worker-frame')
