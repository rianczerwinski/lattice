"""Finding73: maintenance observations cannot change immutable retry bytes."""
import json
import uuid

import pytest

from lattice import snapshot, snapshot_repository
from lattice.repository_backup import RepositoryBackups
from lattice.repository_verification import Scrubber, health, scrub_state
from lattice.snapshot_repository import atomic, identity, sha
from test_repository_backup import backend


@pytest.mark.parametrize('consumer', ['raw', 'semantic'])
@pytest.mark.parametrize('boundary', ['root-intent', 'root-native-ack'])
def test_successful_scrub_preserves_exact_root_retry(lattice_env, tmp_path, backend, monkeypatch, consumer, boundary):
    prior = backend.publish('prior', [])['snapshot']
    selected = (backend.repo.control/'selected.json').read_bytes()
    if consumer == 'semantic':
        source = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='health-retry')
        api = RepositoryBackups(backend)
        def publish():
            return api.import_snapshot('retry', source, baseline=prior)
    else:
        source = tmp_path/'payload'
        source.write_bytes(b'completed round and pending request')
        expected = identity(source)
        def publish():
            return backend.publish('retry', [('retained', source, *expected)],
                                   baseline=prior, expected={'retained':expected})
    original_atomic = snapshot_repository.atomic
    def interrupt_intent(path, value):
        original_atomic(path, value)
        if path == backend.repo.control/'batch-retry-root/intent.json':
            raise InterruptedError('root intent synchronized')
    def interrupt_ack(phase, unit):
        if phase == 'native-ack' and unit == 'retry-root':
            raise InterruptedError('root native acknowledgment lost')
    with monkeypatch.context() as patch:
        if boundary == 'root-intent':
            patch.setattr(snapshot_repository, 'atomic', interrupt_intent)
        else:
            patch.setattr(backend.repo, 'fault', interrupt_ack)
        with pytest.raises(InterruptedError, match='root'):
            publish()
    home = backend.repo.control/'checkpoint-retry'
    root_bytes = (home/'checkpoint.json').read_bytes()
    intent_bytes = (backend.repo.control/'batch-retry-root/intent.json').read_bytes()
    qualification = backend.repo.control/'semantic-retry/qualification.json'
    qualification_bytes = qualification.read_bytes() if consumer == 'semantic' else None
    receipts = {p:p.read_bytes() for p in backend.repo.control.glob('batch-retry-*/receipt.json')}
    assert receipts and all(p.parent.name != 'batch-retry-root' for p in receipts)
    native = backend.repo.snapshots('lattice-unit:'+sha(intent_bytes))
    assert len(native) == (1 if boundary == 'root-native-ack' else 0)
    scrub = Scrubber(backend)
    scrub.enroll()
    target, size = backend.db.execute('SELECT snapshot,bytes FROM coverage ORDER BY enrolled,snapshot LIMIT 1').fetchone()
    count_before = health(backend)['metadata_records']
    assert scrub.step(max_bytes=size, max_seconds=120)['completed_batches_this_step'] == 1
    assert health(backend)['metadata_records'] == count_before+2
    state = scrub_state(backend)
    completed_check = next(v for v in state['intents'].values() if v['snapshot'] == target)
    assert len(state['resolved']) == 1 and not state['pending']

    # An older successful observation cannot resolve a new check of this target.
    def pending_intent():
        intent = {**completed_check, 'check_id':uuid.uuid4().hex}
        path = tmp_path/('pending-'+intent['check_id']+'.json')
        atomic(path, intent)
        backend.repo.admit('pending'+intent['check_id'],
                          {'scrub-intent.json':(path,*identity(path))}, purpose='scrub-intent')
        return intent
    pending = pending_intent()
    with pytest.raises(OSError, match='unresolved scrub intent'):
        publish()
    assert (backend.repo.control/'selected.json').read_bytes() == selected
    assert (home/'checkpoint.json').read_bytes() == root_bytes
    if qualification_bytes is not None:
        assert qualification.read_bytes() == qualification_bytes
    assert all(p.read_bytes() == raw for p,raw in receipts.items())
    scrub.recover(pending['check_id'], max_bytes=size, max_seconds=120)

    # A new control object, exact persisted request, and real native listing are
    # the retry boundary; no source, epoch or qualification is newly admitted.
    from lattice.repository_checkpoint import Checkpoints
    backend.close()
    reopened = Checkpoints(backend.repo)
    backend.db = reopened.db
    calls = []
    original_run = backend.repo.run
    def observe(arguments, **kwargs):
        if arguments[0] == 'backup':
            calls.append(arguments)
        return original_run(arguments, **kwargs)
    monkeypatch.setattr(backend.repo, 'run', observe)
    result = publish()
    assert (home/'checkpoint.json').read_bytes() == root_bytes
    assert (backend.repo.control/'batch-retry-root/intent.json').read_bytes() == intent_bytes
    assert backend.load(result['snapshot']) == json.loads(root_bytes)
    if qualification_bytes is not None:
        assert qualification.read_bytes() == qualification_bytes
    assert all(p.read_bytes() == raw for p,raw in receipts.items())
    assert len(calls) == (0 if native else 1), 'completed native admissions must reconcile without replay'
    if native:
        assert result['snapshot'] == native[0]['id']

    # Already-completed jobs must also observe current uncertainty and corruption.
    newer = pending_intent()
    selected = (backend.repo.control/'selected.json').read_bytes()
    with pytest.raises(OSError, match='unresolved scrub intent'):
        publish()
    assert (backend.repo.control/'selected.json').read_bytes() == selected
    scrub.recover(newer['check_id'], max_bytes=size, max_seconds=120)
    backend.db.execute('INSERT INTO health VALUES(?,?)', ('planted-known-finding', b'{}'))
    backend.db.commit()
    with pytest.raises(OSError, match='known repository corruption'):
        publish()
    assert (backend.repo.control/'selected.json').read_bytes() == selected
