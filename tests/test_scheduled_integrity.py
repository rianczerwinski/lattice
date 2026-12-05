"""Scheduled assembly and native-unit continuation in private repositories."""
from contextlib import contextmanager
from dataclasses import asdict
import fcntl
import importlib.util
import json
from pathlib import Path
import sys
import time

import pytest

from lattice import backup_integrity as integrity, backup_operator as operator
from lattice.repository_checkpoint import Checkpoints
from lattice.repository_operation import operation
from lattice.repository_verification import Scrubber, scrub_state
from lattice.snapshot_repository import Repository, RepositoryLimits, document, identity
from lattice.snapshot_index import SnapshotResourceRefusal
from ops.source_verification import native_restic
from test_backup_operator import config


def settings(tmp_path, root, repo, *, max_bytes=16):
    path = config(tmp_path, root, reservation=True)
    value = json.loads(path.read_text())
    value['worker_limits'].update(wall_seconds=240, terminate_seconds=2)
    value['capture_limits']['deadline_seconds'] = 240
    value['backend'] = {'kind': 'restic-online-v1', 'repository': str(repo.path),
        'kit': str(repo.kit), 'control': str(repo.control), 'limits': asdict(repo.limits)}
    value['integrity'] = {'max_bytes': max_bytes, 'max_seconds': 120, 'max_enroll_batches': 64,
        'catalog_bytes': 16*1024*1024, 'metadata_records': 64, 'reservation_bytes': 128*1024*1024}
    path.write_text(json.dumps(value))
    return path, operator.configuration(path)[1]


@contextmanager
def reservation(tmp_path):
    with (tmp_path/'volume.lock').open('a+b') as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield stream.fileno()


def native(tmp_path, *, min_free_bytes=1024):
    return Repository.initialize(tmp_path/'repo', tmp_path/'kit', tmp_path/'native',
        binary=native_restic(), limits=RepositoryLimits(command_seconds=30, min_free_bytes=min_free_bytes))


def note(tmp_path, phase, **value):
    with (tmp_path/'assertions.jsonl').open('a') as stream:
        stream.write(json.dumps({'phase': phase, **value})+'\n')


@pytest.mark.parametrize('field,value', [('max_bytes', True), ('max_seconds', float('inf')),
    ('max_seconds', float('nan')), ('metadata_records', 0), ('reservation_bytes', 1)])
def test_integrity_configuration_rejects_unbounded_or_unreserved_values(tmp_path, field, value):
    path = config(tmp_path, tmp_path)
    setting = json.loads(path.read_text())
    setting['backend'] = {'kind': 'restic-online-v1', 'repository': '/fixture/repo', 'kit': '/fixture/kit', 'control': '/fixture/control'}
    setting['integrity'] = {'max_bytes': 1024, 'max_seconds': 60, 'max_enroll_batches': 4,
        'catalog_bytes': 4096, 'metadata_records': 16, 'reservation_bytes': 8192}
    setting['integrity'][field] = value
    path.write_text(json.dumps(setting))
    with pytest.raises(ValueError):
        operator.configuration(path)


def test_legacy_configuration_remains_supported(tmp_path):
    path = config(tmp_path, tmp_path)
    _, setting = operator.configuration(path)
    assert integrity.run(setting)['state'] == 'disabled'
    assert 'backend' not in setting


def test_native_operator_resumes_only_unfinished_units(tmp_path, monkeypatch):
    repo = native(tmp_path)
    source = tmp_path/'source'
    source.mkdir()
    payload = tmp_path/'payload'
    payload.write_bytes(b'12345678')
    files = {'payload': (payload, *identity(payload))}
    first = repo.admit('first', files)
    second = repo.admit('second', files)
    # A fresh control admits an already present exact logical unit with zero
    # new packs. It still independently reads the native bytes before receipt.
    packs = {p.name for p in (repo.path/'data').rglob('*') if p.is_file()}
    fresh = Repository(repo.path, repo.kit, tmp_path/'fresh', limits=repo.limits)
    repeated = fresh.admit('first', files)
    assert repeated['snapshot'] == first['snapshot']
    assert fresh.metrics['readback_bytes'] == 8
    assert {p.name for p in (repo.path/'data').rglob('*') if p.is_file()} == packs
    note(tmp_path, 'zero-new-pack-admission-readback', snapshot=first['snapshot'])
    path, setting = settings(tmp_path, source, repo)
    targets = {first['snapshot'], second['snapshot']}
    reads = []
    read = Repository.read_batch
    def interrupted(self, snapshot, *, manifest=None):
        if snapshot in targets:
            reads.append(snapshot)
            if len(reads) == 2:
                raise OSError('planted second target interruption')
        return read(self, snapshot, manifest=manifest)
    with reservation(tmp_path) as fd:
        with monkeypatch.context() as patch:
            patch.setattr(Repository, 'read_batch', interrupted)
            assert operator.main(['integrity', '--config', str(path), '--lease-fd', str(fd)]) == 1
        failed = integrity.status(setting)
        assert failed['state'] == 'failed'
        request_path = repo.control/failed['invocation']/'request.json'
        request_bytes = request_path.read_bytes()
        store = Checkpoints(repo)
        state = scrub_state(store)
        assert len(state['resolved']) == 1 and len(state['pending']) == 1
        completed = next(iter(state['resolved'].values()))
        resolved_bytes = json.dumps(completed, sort_keys=True)
        store.close()
        note(tmp_path, 'one-complete-one-pending', completed=completed['check_id'])
        def observe(self, snapshot, *, manifest=None):
            if snapshot in targets:
                assert snapshot != completed['snapshot'], 'completed target was replayed'
                reads.append(snapshot)
            return read(self, snapshot, manifest=manifest)
        with monkeypatch.context() as patch:
            patch.setattr(Repository, 'read_batch', observe)
            assert operator.main(['integrity', '--config', str(path), '--lease-fd', str(fd)]) == 0
        result = integrity.status(setting)
        assert result['state'] == 'complete' and result['resumed']
        assert result['coverage']['checked_bytes'] == 16
        assert request_path.read_bytes() == request_bytes
        store = Checkpoints(repo)
        after = scrub_state(store)
        assert not after['pending'] and len(after['resolved']) == 2
        assert json.dumps(next(v for v in after['resolved'].values() if v['check_id']==completed['check_id']), sort_keys=True) == resolved_bytes
        store.close()
        assert len(reads) == 3 and result['oldest_age_seconds'] >= 0
        note(tmp_path, 'exact-native-resume', reads=reads, coverage=result['coverage'])
        before = (repo.control/'scheduled-integrity.json').read_bytes()
        with operation(repo.path):
            with pytest.raises(BlockingIOError):
                integrity.run(setting, lease_fds=(fd,))
        assert (repo.control/'scheduled-integrity.json').read_bytes() == before
        # Deadline fails before another target/native mutation and is visible.
        short = {**setting, 'integrity': {**setting['integrity'], 'max_seconds': 0.000001}}
        with pytest.raises(SnapshotResourceRefusal, match='deadline'):
            integrity.run(short, lease_fds=(fd,))
        assert integrity.status(short)['state'] == 'refused'
        refused = integrity.status(short)
        assert refused['native_admission'] == 'not-started'
        corrected = integrity.run(setting, lease_fds=(fd,))
        assert corrected['state'] == 'complete' and not corrected['resumed']
        assert corrected['invocation'] != refused['invocation']
        assert request_path.read_bytes() == request_bytes
        note(tmp_path, 'nonblocking-lease-and-pre-native-deadline-recovery')


def load_wrapper(tmp_path, monkeypatch):
    root = Path(__file__).parents[1]
    modules = {}
    for name, path in (('storage', root/'tests/fixtures/scheduled_storage/storage.py'),
                       ('lattice_backup', root/'ops/lattice_backup.py')):
        spec = importlib.util.spec_from_file_location(name, path)
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, name, module)
        spec.loader.exec_module(module)
        modules[name] = module
    storage, wrapper = modules['storage'], modules['lattice_backup']
    storage.STATE = tmp_path/'storage-state'
    @contextmanager
    def gate(*args, **kwargs):
        assert args[1] >= 128*1024*1024, 'integrity reservation omitted'
        with reservation(tmp_path) as fd:
            yield fd
    monkeypatch.setattr(storage, 'reservation', gate)
    return storage, wrapper


def test_scheduled_wrapper_uses_real_incremental_operator(lattice_env, tmp_path, monkeypatch):
    repo = native(tmp_path)
    root = lattice_env['config'].data_root
    path, setting = settings(tmp_path, root, repo, max_bytes=64*1024*1024)
    storage, wrapper = load_wrapper(tmp_path, monkeypatch)
    monkeypatch.setenv('LATTICE_DATA_DIR', str(root))
    monkeypatch.setattr(sys, 'argv', ['lattice_backup', '--data-root', str(root), '--operator-config', str(path)])
    assert wrapper.main() == 0
    receipt = json.loads((storage.STATE/'lattice-backup.json').read_text())
    assert receipt['phase'] == 'complete'
    publication = receipt['job']['publication']
    assert publication['backend']['kind'] == 'restic-online-v1'
    assert publication['independent_validation']['result']['capture_verified'] is True
    assert receipt['protection']['integrity']['state'] == 'complete'
    assert document(repo.control/'scheduled-integrity.json')['coverage']['population_bytes'] == 0
    note(tmp_path, 'actual-scheduled-wrapper-incremental-publication', snapshot=publication['repository_snapshot'])
    # The next bounded opportunity checks the existing population. Normal
    # publication remains the independently verified online worker path.
    with reservation(tmp_path) as fd:
        result = integrity.run(setting, lease_fds=(fd,))
    assert result['coverage']['completed_batches_this_step'] > 0
    protection = operator.protection(Path(setting['control_root']), max_age_seconds=3600)
    assert protection['integrity']['oldest_age_seconds'] is not None
    assert protection['latest_verified_publication']['sealed_epoch'] == publication['sealed_epoch']
    assert protection['status'] == 'protected'
    note(tmp_path, 'older-coverage-visible-with-seal-age-preserved', coverage=result['coverage'])


def test_native_cancel_stale_selection_and_lost_operator_ack(tmp_path, monkeypatch):
    from lattice.snapshot_index import SnapshotCancelled
    from lattice.snapshot_repository import atomic
    import os
    repo = native(tmp_path)
    source = tmp_path/'source'
    source.mkdir()
    payload = tmp_path/'payload'
    payload.write_bytes(b'12345678')
    receipt = repo.admit('payload', {'payload': (payload, *identity(payload))})
    path, setting = settings(tmp_path, source, repo, max_bytes=8)
    # Integrity must remain usable when a rebuildable selected-root pointer is
    # unreadable. Default backup binding must continue to reject that pointer.
    (repo.control/'selected.json').write_bytes(b'not a valid selection')
    from lattice.backup_repository import bind
    with pytest.raises(ValueError):
        bind(setting['backend'], source)
    original = Repository.run
    observed = []
    def cancelling(self, arguments, **kwargs):
        if arguments == ['cat', 'config']:
            observed.extend((os.fstat(fd).st_dev, os.fstat(fd).st_ino) for fd in self.inherited_fds)
            integrity.cancel(setting)
        return original(self, arguments, **kwargs)
    with reservation(tmp_path) as fd:
        with monkeypatch.context() as patch:
            patch.setattr(Repository, 'run', cancelling)
            with pytest.raises(SnapshotCancelled):
                integrity.run(setting, lease_fds=(fd,))
        status = integrity.status(setting)
        assert status['state']=='cancelled' and not status['repository_ownership_held']
        assert (os.fstat(fd).st_dev, os.fstat(fd).st_ino) in observed
        assert (repo.path.stat().st_dev, repo.path.stat().st_ino) in observed
        result = integrity.run(setting, lease_fds=(fd,))
        assert result['state']=='complete' and result['coverage']['checked_bytes']==8
        note(tmp_path, 'cancel-native-constructor-and-resume', inherited_identities=observed)
        pointer=repo.control/'scheduled-integrity.json'
        previous=document(pointer)
        previous['state']='running'  # Operator ack lost after durable native result.
        atomic(pointer, previous)
        assert integrity.status(setting)['state']=='interrupted'
        read=Repository.read_batch
        def no_replay(self, native, *, manifest=None):
            assert native != receipt['snapshot'], 'completed native check replayed after operator ack loss'
            return read(self,native,manifest=manifest)
        with monkeypatch.context() as patch:
            patch.setattr(Repository,'read_batch',no_replay)
            recovered=integrity.run(setting,lease_fds=(fd,))
        assert recovered['state']=='complete' and recovered['coverage']['oldest_verified_epoch']==result['coverage']['oldest_verified_epoch']
        note(tmp_path, 'native-resolution-survives-operator-ack-loss', coverage=recovered['coverage'])


def test_native_explicit_adoption_preserves_completed_work(tmp_path, monkeypatch, capsys):
    """Real native receipts and CLI adoption; inject only the initial refusal.

    A second admitted intent must survive a phase refusal to exercise adoption
    of accepted work. No pressure, allocation, journal or native result is faked.
    The successor executes a private, actually changed wrapper with the same
    checker, rather than substituting invented code hashes into the binding.
    """
    from contextlib import closing
    import hashlib
    import os
    import shutil
    import subprocess

    floor = 10 * 1024**3
    reserve = 128 * 1024**2
    root = Path(__file__).parents[1]
    spec = importlib.util.spec_from_file_location('adoption_storage',
        root/'tests/fixtures/scheduled_storage/storage.py')
    storage = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(storage)
    assert storage.OPERATING_RESERVE == floor
    # Default to private records; attended qualification can join the installed
    # shared ledger. The same descriptor survives setup and both runtimes.
    reservation_state = Path(os.environ.get('LATTICE_TEST_RESERVATION_STATE', tmp_path/'storage-state'))
    with storage.reservation(tmp_path, reserve, owner='native-integrity-adoption',
            state=reservation_state) as fd:
        repo = native(tmp_path, min_free_bytes=floor)
        repo.inherited_fds = (fd,)
        source = tmp_path/'source'
        source.mkdir()
        payload = tmp_path/'payload'
        payload.write_bytes(b'12345678')
        files = {'payload': (payload, *identity(payload))}
        targets = {repo.admit(unit, files)['snapshot'] for unit in ('first', 'second')}
        assert len(targets) == 2
        path, setting = settings(tmp_path, source, repo, max_bytes=16)
        setting['capture_limits']['min_free_bytes'] = floor
        path.write_text(json.dumps(setting))
        note(tmp_path, 'adoption-ready', targets=sorted(targets), floor=floor,
            reservation_bytes=reserve)

        attempts = []
        read = Repository.read_batch
        def refuse_second(self, snapshot, *, manifest=None):
            if snapshot in targets:
                self._operation.validate(self.path)
                assert fd in self.inherited_fds
                attempts.append(snapshot)
                if len(attempts) == 2:
                    raise SnapshotResourceRefusal('planted second-target phase refusal for adoption')
            return read(self, snapshot, manifest=manifest)
        with monkeypatch.context() as patch:
            patch.setattr(Repository, 'read_batch', refuse_second)
            assert operator.main(['integrity', '--config', str(path), '--lease-fd', str(fd)]) == 1
        initial_output = capsys.readouterr()
        (tmp_path/'initial.stdout').write_text(initial_output.out)
        (tmp_path/'initial.stderr').write_text(initial_output.err)
        initial = integrity.status(setting)
        assert initial['state'] == 'refused' and initial['native_admission'] == 'possible'
        assert attempts == list(dict.fromkeys(attempts)) and len(attempts) == 2
        home = repo.control/initial['invocation']
        preserved = {name:(home/name).read_bytes() for name in ('request.json', 'binding.json')}
        digest = hashlib.sha256(preserved['request.json']).hexdigest()
        request = document(home/'request.json')
        with repo.operation() as lease, repo.locked(), closing(Checkpoints(repo)) as store:
            before = scrub_state(store)
        assert len(before['intents']) == 2
        assert len(before['resolved']) == len(before['pending']) == 1
        completed_id, completed = next(iter(before['resolved'].items()))
        pending_id, pending = next(iter(before['pending'].items()))
        eligible = (set(before['intents']) - set(request['before_intents'])) | set(request['pending_at_start'])
        assert eligible == {completed_id, pending_id}
        assert completed['snapshot'] == attempts[0] and pending['snapshot'] == attempts[1]
        completed_receipt = repo.control/('batch-scrubresult'+completed['check_id'])/'receipt.json'
        receipt_bytes = completed_receipt.read_bytes()
        note(tmp_path, 'accepted-partial-invocation', invocation=home.name,
            request_sha256=digest, native_journal=before)

        # Copy the original bound package, then change only an execution adapter.
        # The child imports this copy and binds the actual files it executes.
        runtime = tmp_path/'successor-runtime'
        package_root = Path(integrity.worker.__file__).resolve().parent
        for name, expected in request['binding']['code'].items():
            original = Path(name)
            assert identity(original)[0] == expected, 'bound source changed during fixture setup'
            successor = runtime/'lattice'/original.relative_to(package_root)
            successor.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(original, successor)
        wrapper = runtime/'lattice/backup_integrity.py'
        with wrapper.open('a') as stream:
            stream.write('\n# Native regression: compatible wrapper execution correction.\n')
        checker = runtime/'lattice/repository_verification.py'
        assert identity(checker)[0] == completed['checker_sha256'] == pending['checker_sha256']
        assert identity(wrapper)[0] != request['binding']['code'][str(package_root/'backup_integrity.py')]
        setting['integrity']['max_bytes'] = 32
        path.write_text(json.dumps(setting))
        trace = tmp_path/'successor-target-reads.jsonl'
        # The transparent observer records only target reads and real lease
        # identities; metadata reads remain ordinary native operations.
        driver = runtime/'observe_cli.py'
        driver.write_text('''import json, os, runpy
from pathlib import Path
from lattice.snapshot_repository import Repository
targets = set(json.loads(os.environ['ADOPTION_TARGETS']))
trace = Path(os.environ['ADOPTION_TRACE'])
fd = int(os.environ['ADOPTION_LEASE_FD'])
read = Repository.read_batch
def observe(self, snapshot, *, manifest=None):
    if snapshot in targets:
        assert fd in self.inherited_fds
        self._operation.validate(self.path)
        reservation = os.fstat(fd)
        operation = os.fstat(self._operation.fd)
        with trace.open('a') as stream:
            stream.write(json.dumps({'snapshot': snapshot,
                'reservation': [reservation.st_dev, reservation.st_ino],
                'operation': [operation.st_dev, operation.st_ino]}) + '\\n')
            stream.flush()
            os.fsync(stream.fileno())
    return read(self, snapshot, manifest=manifest)
Repository.read_batch = observe
runpy.run_module('lattice.backup_operator', run_name='__main__')
''')
        environment = {**os.environ, 'PYTHONPATH': str(runtime), 'PYTHONDONTWRITEBYTECODE': '1',
            'ADOPTION_TARGETS': json.dumps(sorted(targets)), 'ADOPTION_TRACE': str(trace),
            'ADOPTION_LEASE_FD': str(fd)}
        def invoke(label, expected_digest):
            command = [sys.executable, str(driver), 'integrity', '--config', str(path),
                '--lease-fd', str(fd), '--adopt-invocation', home.name,
                '--expected-request-sha256', expected_digest]
            note(tmp_path, label+'-start', command=command)
            with (tmp_path/(label+'.stdout')).open('w') as stdout, \
                    (tmp_path/(label+'.stderr')).open('w') as stderr:
                result = subprocess.run(command, cwd=runtime, env=environment,
                    pass_fds=(fd,), stdout=stdout, stderr=stderr, timeout=240)
            note(tmp_path, label+'-exit', returncode=result.returncode)
            return result.returncode

        wrong = ('0' if digest[0] != '0' else '1') + digest[1:]
        assert invoke('wrong-digest', wrong) == 1
        refusal = json.loads((tmp_path/'wrong-digest.stdout').read_text())
        assert 'original request digest differs' in refusal['message']
        assert not trace.exists(), 'wrong request digest reread a native target'
        assert not list(home.glob('execution-*.json'))
        for name, raw in preserved.items():
            assert (home/name).read_bytes() == raw

        assert invoke('adopt', digest) == 0
        result = json.loads((tmp_path/'adopt.stdout').read_text())
        assert result['state'] == 'complete' and result['resumed']
        assert result['invocation'] == home.name and not result['remaining_intents']
        assert result['original_request_sha256'] == digest
        records = list(home.glob('execution-*.json'))
        assert len(records) == 1 and result['execution_record'] == str(records[0])
        execution = document(records[0])
        assert execution['execution_binding']['configuration']['integrity']['max_bytes'] == 32
        assert execution['execution_binding']['code'][str(wrapper)] == identity(wrapper)[0]
        assert execution['checker_sha256'] == identity(checker)[0]
        observations = [json.loads(line) for line in trace.read_text().splitlines()]
        assert [item['snapshot'] for item in observations] == [pending['snapshot']]
        info, native_info = os.fstat(fd), repo.path.stat()
        assert observations[0]['reservation'] == [info.st_dev, info.st_ino]
        assert observations[0]['operation'] == [native_info.st_dev, native_info.st_ino]
        for name, raw in preserved.items():
            assert (home/name).read_bytes() == raw
        assert completed_receipt.read_bytes() == receipt_bytes
        with repo.operation() as lease, repo.locked(), closing(Checkpoints(repo)) as store:
            after = scrub_state(store)
        assert after['intents'] == before['intents'] and not after['pending']
        assert set(after['resolved']) == eligible and after['resolved'][completed_id] == completed
        assert after['resolved'][pending_id]['check_id'] == pending['check_id']
        assert result['coverage']['checked_bytes'] == 16
        assert result['coverage']['oldest_verified_epoch'] == completed['verified_epoch']
        note(tmp_path, 'adopted-outstanding-only', result=result, native_journal=after,
            target_reads=observations, completed_receipt_sha256=hashlib.sha256(receipt_bytes).hexdigest())
    # Both ownership gates are released; retained files support inspection.
    with operation(repo.path):
        pass
    with pytest.raises(OSError):
        os.fstat(fd)
    note(tmp_path, 'adoption-leases-released')
