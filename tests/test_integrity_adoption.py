"""Explicit execution adoption; real CLI/binding/lease, synthetic native journal."""
from contextlib import nullcontext
import copy
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from lattice import backup_integrity as integrity, backup_operator as operator
from lattice.snapshot_repository import atomic, document
from lattice.snapshot_index import SnapshotResourceRefusal
from test_integrity_recovery import fixture, predecessor, observer, synthetic


def accepted(fixture, monkeypatch, *, completed=False):
    path, setting, fd = fixture
    home, previous = predecessor(setting, 'refused')
    previous['native_admission'] = 'possible'
    atomic(home.parent/'scheduled-integrity.json', previous)
    from lattice import repository_verification
    checker = integrity.worker._digest(Path(repository_verification.__file__))
    base = {'repository_id':'a'*64, 'snapshot':'d'*64, 'byte_count':16, 'checker_sha256':checker}
    intents = {'completed-intent':{**base, 'check_id':'1'*32},
        'pending-intent':{**base, 'check_id':'2'*32},
        'shared-new-intent':{**base, 'check_id':'3'*32}}
    # The original baseline includes a resolved unit and a shared pending unit.
    # A later global intent is eligible regardless of its causal operator.
    resolved = {'completed-intent':{**intents['completed-intent'], 'verified_epoch':1}}
    if completed:
        resolved.update({k:{**v, 'verified_epoch':2} for k,v in intents.items() if k != 'completed-intent'})
    state = {'intents':intents, 'pending':{} if completed else
        {k:v for k,v in intents.items() if k != 'completed-intent'},
        'resolved':resolved, 'corrupt':[]}
    calls = []
    coverage = {'checked_bytes':48, 'oldest_verified_epoch':1}
    def recover(check, **kwargs):
        calls.append((check, kwargs['max_bytes']))
        if kwargs['max_bytes'] < 16:
            raise SnapshotResourceRefusal('scrub recovery exceeds selected budget')
        key = next(k for k,v in state['pending'].items() if v['check_id'] == check)
        state['resolved'][key] = {**state['pending'].pop(key), 'verified_epoch':3}
        return coverage
    observer(monkeypatch, setting)
    synthetic(monkeypatch, setting, state=state, recover=recover,
        step=lambda **k: pytest.fail('adoption replayed target through a new check'), status=lambda: coverage)
    # Wrap existing synthetic constructor to expose the actual-identity and
    # catalog-lock seam; no subprocess or target read is permitted.
    original_repo = integrity.Repository
    def repo(*a, **kw):
        value = original_repo(*a, **kw)
        value.repository_id = 'a'*64
        value.locked = nullcontext
        return value
    monkeypatch.setattr(integrity, 'Repository', repo)
    digest = hashlib.sha256((home/'request.json').read_bytes()).hexdigest()
    preserved = {name:(home/name).read_bytes() for name in ('request.json','binding.json')}
    return SimpleNamespace(path=path, config=setting, fd=fd, home=home, digest=digest,
        state=state, calls=calls, preserved=preserved)


def adopt(case, **kwargs):
    return integrity.run(case.config, lease_fds=(case.fd,), adopt_invocation=case.home.name,
        expected_request_sha256=case.digest, **kwargs)


def assert_original(case):
    for name, raw in case.preserved.items():
        assert (case.home/name).read_bytes() == raw
    assert document(case.home/'request.json')['before_intents'] == ['completed-intent']
    assert document(case.home/'request.json')['pending_at_start'] == ['pending-intent']


def corrected(case, amount=32):
    case.config['integrity']['max_bytes'] = amount


def cli(case):
    case.path.write_text(json.dumps(case.config))
    return operator.main(['integrity', '--config', str(case.path), '--lease-fd', str(case.fd),
        '--adopt-invocation', case.home.name, '--expected-request-sha256', case.digest])


def test_increased_budget_after_accepted_refusal_through_cli(fixture, monkeypatch, capsys):
    case = accepted(fixture, monkeypatch)
    with pytest.raises(SnapshotResourceRefusal, match='selected budget'):
        integrity.run(case.config, lease_fds=(case.fd,))
    corrected(case)
    assert cli(case) == 75  # one other globally eligible pending check remains
    result = json.loads(capsys.readouterr().out)
    assert result['state'] == 'paused' and result['invocation'] == case.home.name
    assert result['resumed']
    assert case.calls == [('2'*32,8), ('2'*32,32)]
    assert result['remaining_intents'] == ['shared-new-intent']
    assert_original(case)


def test_wrapper_code_and_python_change_with_exact_checker(fixture, monkeypatch):
    case = accepted(fixture, monkeypatch, completed=True)
    old = integrity.worker._code()
    key = next(k for k in old if Path(k).name == 'backup_integrity.py')
    monkeypatch.setattr(integrity.worker, '_code', lambda: {**old,key:'b'*64})
    monkeypatch.setattr(integrity.sys, 'version', integrity.sys.version+' compatible-wrapper-runtime')
    assert adopt(case)['state'] == 'complete'
    assert case.calls == []
    assert_original(case)


def test_completed_receipts_preserved_without_target_replay(fixture, monkeypatch):
    case = accepted(fixture, monkeypatch, completed=True)
    completed_before = copy.deepcopy(case.state['resolved'])
    receipt = case.home/'completed-receipt.json'
    atomic(receipt, completed_before)
    raw = receipt.read_bytes()
    corrected(case)
    assert adopt(case)['coverage']['oldest_verified_epoch'] == 1
    assert case.state['resolved'] == completed_before and receipt.read_bytes() == raw
    assert case.calls == []
    assert_original(case)


def test_interrupted_adoption_reuses_record_then_exact_resume(fixture, monkeypatch):
    case = accepted(fixture, monkeypatch, completed=True)
    corrected(case)
    original = integrity.atomic
    def interrupted(path, value):
        original(path, value)
        if Path(path).name.startswith('execution-'):
            raise KeyboardInterrupt('after durable adoption before dispatch')
    monkeypatch.setattr(integrity, 'atomic', interrupted)
    with pytest.raises(KeyboardInterrupt):
        adopt(case)
    records = list(case.home.glob('execution-*.json'))
    assert len(records) == 1 and case.calls == []
    raw = records[0].read_bytes()
    monkeypatch.setattr(integrity, 'atomic', original)
    assert integrity.run(case.config, lease_fds=(case.fd,))['state'] == 'complete'
    assert records[0].read_bytes() == raw and case.calls == []
    assert_original(case)


def test_subsequent_compatible_adoption_preserves_first_record_and_progress(fixture, monkeypatch):
    case = accepted(fixture, monkeypatch)
    corrected(case)
    assert adopt(case)['state'] == 'paused'
    first = next(case.home.glob('execution-*.json'))
    raw = first.read_bytes()
    resolved = copy.deepcopy(case.state['resolved'])
    corrected(case, 64)
    assert adopt(case)['state'] == 'complete'
    assert case.calls == [('2'*32,32), ('3'*32,64)]
    assert first.read_bytes() == raw and len(list(case.home.glob('execution-*.json'))) == 2
    assert all(case.state['resolved'][k] == v for k,v in resolved.items())
    assert_original(case)


@pytest.mark.parametrize('damage', ['checker-code','checker-intent','checker-helper','repository','kit','actual-repository', 'journal-missing', 'journal-corrupt'])
def test_adoption_refuses_unproven_compatibility_or_native_evidence(fixture, monkeypatch, damage):
    case = accepted(fixture, monkeypatch)
    corrected(case)
    if damage in {'checker-code','checker-helper'}:
        old = integrity.worker._code()
        name = 'repository_verification.py' if damage == 'checker-code' else 'snapshot_repository.py'
        key = next(k for k in old if Path(k).name == name)
        monkeypatch.setattr(integrity.worker, '_code', lambda: {**old,key:'b'*64})
    elif damage == 'checker-intent':
        case.state['intents']['pending-intent']['checker_sha256'] = 'b'*64
    elif damage == 'repository':
        atomic(Path(case.config['backend']['kit'])/'recovery.json',
            {**document(Path(case.config['backend']['kit'])/'recovery.json'), 'repository_id':'b'*64})
    elif damage == 'kit':
        binary = Path(case.config['backend']['kit'])/'restic'
        binary.write_bytes(b'different checker binary')
        settings = Path(case.config['backend']['kit'])/'recovery.json'
        atomic(settings, {**document(settings), 'binary_sha256':hashlib.sha256(binary.read_bytes()).hexdigest()})
    elif damage == 'actual-repository':
        original = integrity.Repository
        def wrong(*a, **kw):
            value = original(*a, **kw)
            value.repository_id = 'b'*64
            return value
        monkeypatch.setattr(integrity, 'Repository', wrong)
    elif damage == 'journal-missing':
        case.state['intents'].pop('completed-intent')
    else:
        case.state['corrupt'] = [{'failed_snapshot':'d'*64}]
    with pytest.raises(OSError):
        adopt(case)
    assert case.calls == [] and not list(case.home.glob('execution-*.json'))
    assert_original(case)


@pytest.mark.parametrize('damage', ['wrong-digest', 'wrong-invocation', 'missing', 'corrupt'])
def test_adoption_requires_exact_intact_original_request(fixture, monkeypatch, damage):
    case = accepted(fixture, monkeypatch)
    corrected(case)
    if damage == 'wrong-digest':
        case.digest = 'b'*64
    elif damage == 'wrong-invocation':
        case.home = case.home.with_name('integrity-different')
    else:
        original = integrity.document
        def broken(path):
            if Path(path) == case.home/'request.json':
                if damage == 'missing':
                    raise FileNotFoundError('original request unavailable; restore hash-bound copy')
                raise ValueError('original request corrupt; proof unavailable')
            return original(path)
        monkeypatch.setattr(integrity, 'document', broken)
    with pytest.raises((OSError,ValueError)):
        adopt(case)
    assert case.calls == []
    if damage != 'wrong-invocation':
        assert not list(case.home.glob('execution-*.json'))
        assert_original(case)


def test_adoption_never_bypasses_live_reservation(fixture, monkeypatch):
    case = accepted(fixture, monkeypatch)
    corrected(case)
    with pytest.raises(ValueError, match='reservation'):
        integrity.run(case.config, adopt_invocation=case.home.name, expected_request_sha256=case.digest)
    assert case.calls == [] and not list(case.home.glob('execution-*.json'))
