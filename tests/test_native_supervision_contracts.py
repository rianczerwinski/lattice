"""Package consumers of optional supervision; no native/helper authority emulation.

Explicit doubles implement only dispatch/observation contracts. Real helper and
installed descriptor/resource qualification remain separate evidence.
"""
from contextlib import contextmanager
from io import BytesIO
import os
from pathlib import Path
import subprocess
from types import SimpleNamespace

import pytest

from lattice import snapshot_repository as repository
from lattice.execution import process as transport


@pytest.fixture
def repo(tmp_path):
    # Bypass only kit authentication/init, which would execute native Restic.
    item = object.__new__(repository.Repository)
    item.path, item.kit, item.control = (tmp_path / name for name in ('repo', 'kit', 'control'))
    for path in (item.path, item.kit, item.control):
        path.mkdir()
    item.binary = item.kit / 'not-executed'
    item.repository_id = 'a' * 64
    item.limits = repository.RepositoryLimits(min_free_bytes=1, command_seconds=30)
    item.native_route_required = False
    item.inherited_fds = ()
    item._operation = item._lock = None
    item.commands = 0
    item.cancel = None
    return item


class Observer:
    """Legacy allocation callback contract, without shared-catalog decisions."""
    def __init__(self):
        self.events = []

    def watch(self, path, *, tree=False):
        self.events.append(('watch', path, tree))

    def replace(self, path):
        self.events.append(('replace', path))

    def settle(self, path):
        self.events.append(('settle', path))

    def tick(self):
        self.events.append(('tick',))

    def native_started(self, pid, home, *, pgid):
        self.events.append(('started', pid, home, pgid))

    def native_finished(self, pid, home):
        self.events.append(('finished', pid, home))


class Bridge:
    """Already validated enclosing bundle supplied by the real helper in use."""
    def __init__(self, descriptors=(), error=None):
        self.descriptors, self.error, self.events = descriptors, error, []

    def pass_fds(self):
        self.events.append('descriptors')
        return self.descriptors

    def started(self, proc):
        self.events.append(('started', proc))

    def finish(self, proc):
        assert proc.poll() is not None, 'settlement before reap'
        self.events.append(('finish', proc))
        if self.error is not None:
            raise self.error


@pytest.fixture
def launch(monkeypatch):
    calls = []

    def install(*, returncode=0, write=None):
        class Process:
            pid = os.getpid()  # Only getpgid observes this; no real signals allowed.

            def __init__(self, command, **kwargs):
                self.returncode = None
                calls.append((command, kwargs, self))
                if write is not None:
                    write(command, kwargs)

            def wait(self, timeout=None):
                if self.returncode is None:
                    self.returncode = returncode
                return self.returncode

            def poll(self):
                return self.returncode

            def terminate(self):
                self.returncode = -15

            def kill(self):
                self.returncode = -9

        monkeypatch.setattr(repository.subprocess, 'Popen', Process)
        return calls

    return install


@pytest.mark.regression
def test_repository_merges_bridge_and_operation_descriptors(repo, launch, monkeypatch, tmp_path):
    with (tmp_path / 'reservation').open('w+b') as reservation, \
         (tmp_path / 'ownership').open('w+b') as ownership, \
         (tmp_path / 'operation').open('w+b') as operation, \
         (tmp_path / 'catalog-lock').open('w+b') as lock:
        expected = tuple(stream.fileno() for stream in (reservation, ownership, operation, lock))
        bridge = Bridge(expected[:2])
        observer = Observer()
        observer.ownership_fds = ()  # An arbitrary attribute is not bridge authority.
        observer.prepare_native = lambda *args: bridge
        monkeypatch.setattr(repository, 'allocation_observer', lambda: observer)
        repo.inherited_fds = (expected[0],)

        def validate(path):
            assert path == repo.path
            return expected[2]

        repo._operation = SimpleNamespace(validate=validate)
        repo._lock = expected[3]
        calls = launch()
        output = repo.run(['snapshots'])
        _, options, proc = calls[0]
        assert options['pass_fds'] == expected
        assert options['start_new_session'] is False
        assert bridge.events == ['descriptors', ('started', proc), ('finish', proc)]
        assert repository.document(output.parent / 'result.json')['settled'] is True


@pytest.mark.contract
@pytest.mark.parametrize('observed', [False, True], ids=['default', 'legacy-observer'])
def test_repository_legacy_route_remains_detached(repo, launch, monkeypatch, observed):
    observer = Observer() if observed else None
    monkeypatch.setattr(repository, 'allocation_observer', lambda: observer)
    calls = launch()
    output = repo.run(['snapshots'])
    _, options, proc = calls[0]
    assert options['start_new_session'] is True
    assert options['pass_fds'] == ()
    assert repository.document(output.parent / 'result.json')['settled'] is True
    if observed:
        assert ('watch', output.parent, True) in observer.events
        assert ('started', proc.pid, output.parent, os.getpgid(proc.pid)) in observer.events
        assert ('finished', proc.pid, output.parent) in observer.events
        assert ('settle', output.parent / 'result.json') in observer.events


@pytest.mark.regression
@pytest.mark.parametrize('refuse', [False, True], ids=['admitted', 'refused-before-allocation'])
def test_readback_preadmits_exact_target_before_payload_or_mkdir(repo, launch, monkeypatch, refuse):
    snapshot, payload = 'b' * 64, b'completed round'
    body = {'contract_version': 'LatticeRepositoryBatch/1.0', 'repository_id': repo.repository_id,
            'files': {'payload': {'byte_count': len(payload), 'sha256': repository.sha(payload)}}}
    manifest = repository.BatchManifest(snapshot, repository.canonical_bytes(body))
    events = []
    refusal = OSError('readback admission refused')
    observer, bridge = Observer(), Bridge()

    def prepare(path, control, target, selected):
        assert (path, control, selected) == (repo.path, repo.control, snapshot)
        assert target.parent == control and target.name.startswith('readback-')
        assert not target.exists() and events == []
        if refuse:
            raise refusal
        events.append(('admitted', target))

    def claim(target, kind):
        assert events == [('admitted', target)], 'payload allocation before exact admission'
        assert kind == 'readback' and not target.exists()
        events.append(('claim', target))

    def created(target):
        assert target.is_dir()
        events.append(('created', target))

    def dispatch(path, control, home, arguments):
        target = Path(arguments[3])
        assert arguments == ['restore', snapshot, '--target', str(target), '--verify', '--quiet']
        assert events == [('admitted', target), ('claim', target), ('created', target)]
        events.append(('dispatch', target))
        return bridge

    def write(command, options):
        target = Path(command[command.index('--target') + 1])
        (target / 'batch.json').write_bytes(manifest.raw)
        (target / 'payload').write_bytes(payload)

    observer.prepare_readback, observer.prepare_native = prepare, dispatch
    monkeypatch.setattr(repository, 'allocation_observer', lambda: observer)
    repo.admission_scratch = SimpleNamespace(claim=claim, created=created,
        ready=lambda target: events.append(('ready', target)))
    calls = launch(write=write)
    if refuse:
        with pytest.raises(OSError) as caught:
            repo.read_batch(snapshot, manifest=manifest)
        assert caught.value is refusal
        assert events == [] and calls == []
        assert list(repo.control.iterdir()) == []
    else:
        target, actual = repo.read_batch(snapshot, manifest=manifest)
        assert actual == body and (target / 'payload').read_bytes() == payload
        assert events[-1] == ('ready', target)
        assert len(calls) == 1


@pytest.mark.regression
@pytest.mark.parametrize('failure', ['nonzero', 'cancel', 'settlement-only'])
def test_repository_failed_settlement_retains_command_cause_and_no_ready(repo, launch, monkeypatch, failure):
    settlement = OSError('descriptor settlement unavailable')
    bridge, observer = Bridge(error=settlement), Observer()
    observer.prepare_native = lambda *args: bridge
    monkeypatch.setattr(repository, 'allocation_observer', lambda: observer)
    ready = []
    repo.payload_scratch = SimpleNamespace(claim=lambda *args: None, created=lambda *args: None,
                                           ready=ready.append)
    if failure == 'cancel':
        repo.cancel = lambda: True
    calls = launch(returncode=7 if failure == 'nonzero' else 0)
    expected = OSError if failure == 'settlement-only' else BaseExceptionGroup
    with pytest.raises(expected) as caught:
        repo.run(['dump', 'b' * 64, '/payload'])
    if failure == 'settlement-only':
        assert caught.value is settlement
    else:
        command, completion = caught.value.exceptions
        assert completion is settlement
        if failure == 'nonzero':
            assert isinstance(command, repository.NativeCommandFailure) and command.returncode == 7
        else:
            assert isinstance(command, repository.SnapshotCancelled)
    result = repository.document(next(repo.control.glob('native-*/result.json')))
    assert result['settled'] is False and ready == []
    assert result['settlement_error'] == {'type': 'OSError', 'message': str(settlement)}
    if failure == 'settlement-only':
        assert result['command_error'] is None
    else:
        assert result['command_error']['type'] == type(command).__name__
    assert calls[0][2].poll() is not None


@pytest.mark.contract
def test_provider_hook_defaults_to_ordinary_owned_process(monkeypatch):
    assert transport._PRIVATE_OWNED_PROCESS is None
    launched, stopped = [], []

    class Process:
        pid = 12345
        stdin, stdout, stderr = None, None, None

        def poll(self):
            return 0

    def popen(command, **options):
        proc = Process()
        proc.stdin, proc.stdout, proc.stderr = (
            BytesIO() if options[channel] == subprocess.PIPE else None
            for channel in ('stdin', 'stdout', 'stderr'))
        launched.append((command, options, proc))
        return proc

    monkeypatch.setattr(transport.subprocess, 'Popen', popen)
    monkeypatch.setattr(transport, 'terminate_process_group', stopped.append)
    env = {'HOME': '/selected-home'}
    with transport._owned_process(['selected-provider'], has_input=True, cwd=None, env=env) as (proc, stop):
        assert launched[0][0] == ['selected-provider']
        assert launched[0][1] == dict(stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, cwd=None, env=env, start_new_session=True)
        assert len(launched) == 2  # Ordinary parent-death watchdog remains active.
        stop()
    assert stopped == [proc]
    assert all(stream.closed for stream in (proc.stdin, proc.stdout, proc.stderr))


@pytest.mark.contract
def test_provider_hook_dispatches_exact_callback_contract(monkeypatch, tmp_path):
    command, env, sentinel = ['selected-provider', '--flag'], {'HOME': '/selected-home'}, object()
    stopped, events = [], []

    @contextmanager
    def owned(actual, **options):
        assert actual is command
        assert options == dict(has_input=False, cwd=tmp_path, env=env)
        events.append('entered')
        try:
            yield sentinel, lambda: stopped.append(sentinel)
        finally:
            events.append('completed')

    def forbidden(*args, **kwargs):
        pytest.fail('private callback dispatched ordinary Popen/watchdog')

    monkeypatch.setattr(transport, '_PRIVATE_OWNED_PROCESS', owned)
    monkeypatch.setattr(transport.subprocess, 'Popen', forbidden)
    primary = RuntimeError('caller failure')
    with pytest.raises(RuntimeError) as caught:
        with transport._owned_process(command, has_input=False, cwd=tmp_path, env=env) as (proc, stop):
            assert proc is sentinel
            stop()
            raise primary
    assert caught.value is primary
    assert stopped == [sentinel] and events == ['entered', 'completed']
