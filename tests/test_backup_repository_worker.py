"""Real worker/native transport with retained interruption boundaries.

Anonymous descriptor measurements are a controlled input. Actual platform
descriptor qualification has its own native tests and installed obligation.
"""
from dataclasses import asdict
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from lattice import backup_operator as operator, backup_worker as worker
from lattice import backup_repository as bridge
from lattice.snapshot_repository import Repository, RepositoryLimits, atomic
from lattice.repository_checkpoint import Checkpoints
from lattice.contracts import ProjectCreate
from conftest import completed_invocation
from test_snapshot_restore_boundary import pending
from test_backup_operator import config
from test_backup_worker import wait_for
from ops.source_verification import native_restic


DELAY_NATIVE = r'''
import json, os, subprocess, sys, time
from pathlib import Path
home, descriptors, *command = sys.argv[1:]
home = Path(home)
fds = tuple(json.loads(descriptors))
result = subprocess.run(command, pass_fds=fds)
if result.returncode:
    raise SystemExit(result.returncode)
(home / 'native-admitted.json').write_text(json.dumps({'pid':os.getpid(), 'argv':command,
    'descriptors':[{'fd':fd, 'dev':os.fstat(fd).st_dev, 'ino':os.fstat(fd).st_ino} for fd in fds]}))
deadline = time.monotonic() + 90
while not (home / 'native-release').exists() and time.monotonic() < deadline:
    time.sleep(.02)
raise SystemExit(0 if (home / 'native-release').exists() else 72)
'''


CHILD = r'''
import sys, runpy, time, subprocess, json
from pathlib import Path
sys.path.insert(0, str(Path(sys.argv[1]).parent))
scope = runpy.run_path(sys.argv[1])
from lattice import backup_worker as worker, repository_online as online
from lattice.snapshot_index import check_resources
from lattice import backup_allocation as allocation
def descriptor_fixture(pgid, home, *, retain=None):
    now = time.monotonic()
    return dict(state='observed-open-unlinked', pgid=pgid, coverage='complete',
        reference_coverage='lsof-unlinked-cross-check', processes=[], files=[],
        started_monotonic=now, finished_monotonic=now,
        fixture_note='Controlled empty descriptor input; actual process lifetime and OS locks are tested separately.')
allocation.native_unlinked = descriptor_fixture
mode, home, attempt, *fds = sys.argv[2:]
home = Path(home)
if mode == 'capture':
    native_popen = subprocess.Popen
    def native(argv, **kwargs):
        if (str(argv[0]).endswith('/restic') and 'backup' in argv
                and (home / 'delay-native').exists() and not (home / 'native-admitted.json').exists()):
            argv = [sys.executable, '-c', scope['DELAY_NATIVE'], str(home),
                    json.dumps(kwargs.get('pass_fds', ())), *argv]
        return native_popen(argv, **kwargs)
    subprocess.Popen = native
    prepare = online._Capture.prepare
    def stop_after_prepared(self):
        prepare(self)
        if (home.parent / 'block').exists():
            (home / 'prepared-boundary').write_text(str(self.staging))
            while (home.parent / 'block').exists():
                check_resources()
                time.sleep(.02)
    online._Capture.prepare = stop_after_prepared
    raise SystemExit(worker._capture(home, attempt, tuple(map(int, fds))))
original = subprocess.Popen
def child(argv, **kwargs):
    marker = argv.index('-m') if '-m' in argv else -1
    if marker >= 0 and argv[marker+1:marker+3] == ['lattice.backup_worker', 'capture']:
        argv = [sys.executable, '-c', scope['CHILD'], sys.argv[1], 'capture', *argv[marker+3:]]
    return original(argv, **kwargs)
subprocess.Popen = child
worker._supervise(home, attempt, int(fds[0]), tuple(map(int, fds[1:])))
'''


def settled(controller, job):
    def done():
        state = controller.status(job)
        return state if not state['ownership_held'] and state['state'] != 'starting' else None
    return wait_for(done, seconds=240)


def exclusive_available(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY) if path.is_dir() else os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
        return True
    finally:
        os.close(fd)


def assert_recovered_boundary(store, snapshot, destination, *, seal, manifest_sha256, conversation, foreground):
    """Compare real published recovery to truth captured before cancellation."""
    from contextlib import closing
    import sqlite3
    restored = store.restore(snapshot, destination)
    assert restored['restored'] and restored['snapshot'] == snapshot, restored
    assert worker._digest(destination/'lattice.sqlite3') == seal
    assert worker._digest(destination/'snapshot.json') == manifest_sha256
    with closing(sqlite3.connect((destination/'lattice.sqlite3').as_uri() + '?mode=ro&immutable=1', uri=True)) as db:
        assert db.execute('SELECT count(*) FROM conversations WHERE conversation_id=?', (conversation,)).fetchone() == (1,)
        assert db.execute('SELECT count(*) FROM projects WHERE project_id=?', (foreground,)).fetchone() == (0,)
        request = db.execute('SELECT request_json,state FROM conversation_rounds WHERE conversation_id=? AND ordinal=1', (conversation,)).fetchone()
        assert request is not None and request[1] == 'queued', request
        assert json.loads(request[0])['prompt'] == 'Exact retained request λ'
        answer = hashlib.sha256(b'exact opaque old answer').hexdigest()
        assert db.execute('SELECT count(*) FROM invocations i JOIN context_blocks b ON b.block_id=i.output_block_id WHERE i.state=? AND b.content_sha256=?', ('imported', answer)).fetchone() == (1,)
    return restored


def worker_checkpoint(temporary, phase, **values):
    """Retain completed native assertions outside pytest's passed-fixture cleanup."""
    checkpoint_home = os.environ.get('LATTICE_SOURCE_CHECKPOINT')
    node = os.environ.get('PYTEST_CURRENT_TEST', '').rsplit(' ', 1)[0]
    if checkpoint_home:
        key = hashlib.sha256((str(temporary)+'\0'+node).encode()).hexdigest()
        journal = Path(checkpoint_home)/('native-worker-'+key+'.jsonl')
    else:
        journal = temporary/'worker-assertions.jsonl'
    with journal.open('a') as stream:
        stream.write(json.dumps({'phase': phase, 'nodeid': node, 'fixture': str(temporary), **values})+'\n')
        stream.flush()
        os.fsync(stream.fileno())
    return journal


def test_completed_native_assertions_survive_passed_fixture_retirement(tmp_path, monkeypatch):
    evidence = tmp_path/'source-checks'
    evidence.mkdir()
    temporary = tmp_path/'temporary'
    temporary.mkdir()
    monkeypatch.setenv('LATTICE_SOURCE_CHECKPOINT', str(evidence))
    monkeypatch.setenv('PYTEST_CURRENT_TEST', 'native::worker[supported] (call)')
    journal = worker_checkpoint(temporary, 'sealed', seal='exact original seal')
    assert journal.parent == evidence
    assert worker_checkpoint(temporary, 'restored', seal='exact original seal') == journal
    temporary.rmdir()  # The known empty fixture only; retained evidence is outside it.
    rows = [json.loads(line) for line in journal.read_text().splitlines()]
    assert [row['phase'] for row in rows] == ['sealed', 'restored']
    assert all(row['seal'] == 'exact original seal' for row in rows)
    assert all(row['nodeid'] == 'native::worker[supported]' for row in rows)
    monkeypatch.setenv('PYTEST_CURRENT_TEST', 'native::worker[orphan] (call)')
    other = worker_checkpoint(temporary, 'refused', retained_registrations=1)
    assert other != journal and other.parent == evidence
    assert len(journal.read_text().splitlines()) == 2


def test_unassembled_native_runner_refuses_without_launch(tmp_path, monkeypatch):
    for name in ('source', 'repo', 'kit', 'control'):
        (tmp_path/name).mkdir()
    binary = b'not executable; assembly fixture only'
    (tmp_path/'kit/restic').write_bytes(binary)
    atomic(tmp_path/'kit/recovery.json', {
        'repository_id': 'a'*64, 'binary_sha256': hashlib.sha256(binary).hexdigest()})
    backend = {'kind': bridge.KIND, 'repository': str(tmp_path/'repo'),
        'kit': str(tmp_path/'kit'), 'control': str(tmp_path/'control')}
    monkeypatch.setattr(bridge, 'Repository', lambda: None)
    monkeypatch.setattr(worker.subprocess, 'Popen', lambda *a, **k: pytest.fail('unsafe native launch'))
    with pytest.raises(RuntimeError, match='inherit resource descriptors'):
        bridge.bind(backend, tmp_path/'source')


@pytest.mark.parametrize('supervisor_loss', [False, True], ids=['supported-resume', 'unqualified-orphan-refusal'])
def test_worker_native_warm_boundary_resume_and_holds(lattice_env, tmp_path, monkeypatch, supervisor_loss, record_property):
    record_property('native_descriptor_observation', 'controlled fixture; running-OS qualification remains separate')
    def checkpoint(phase, **values):
        worker_checkpoint(tmp_path, phase, **values)
    root = lattice_env['config'].data_root
    completed_invocation(lattice_env, 'exact old question', 'exact opaque old answer')
    conversation, _ = pending(lattice_env)
    repo = Repository.initialize(tmp_path/'repo', tmp_path/'kit', tmp_path/'native',
        binary=native_restic(), limits=RepositoryLimits(command_seconds=45, min_free_bytes=1024))
    settings = config(tmp_path, root, reservation=True)
    value = json.loads(settings.read_text())
    value['worker_limits'].update(wall_seconds=240, terminate_seconds=2)
    value['capture_limits'].update(deadline_seconds=240)
    value['backend'] = {'kind': bridge.KIND, 'repository': str(repo.path), 'kit': str(repo.kit),
        'control': str(repo.control), 'limits': asdict(repo.limits)}
    settings.write_text(json.dumps(value))
    original_popen = subprocess.Popen
    supervisors = []
    def launch(argv, **kwargs):
        marker = argv.index('-m') if '-m' in argv else -1
        if marker >= 0 and argv[marker+1:marker+3] == ['lattice.backup_worker', 'supervise']:
            argv = [sys.executable, '-c', CHILD, __file__, 'supervise', *argv[marker+3:]]
            process = original_popen(argv, **kwargs)
            supervisors.append(process)
            return process
        return original_popen(argv, **kwargs)
    monkeypatch.setattr(subprocess, 'Popen', launch)
    controller = worker.BackupWorker(tmp_path/'jobs')
    reservation = tmp_path/'volume.lock'
    # This fixture owns a real subprocess worker/native transport, not the
    # ordinary managed launcher. Its admission/refusal contract has separate
    # coverage in test_ordinary_managed_launcher; no qualification is minted here.
    from lattice.snapshot_capture import CaptureLimits
    from lattice.snapshot_index import InventoryLimits
    from lattice.snapshot_verification import ValidationLimits
    verifier = operator.verifier_module()
    validation = {**asdict(InventoryLimits(**value.get('row_limits', {}))),
        'spool_bytes': CaptureLimits(**value['capture_limits']).max_spool_bytes}
    ValidationLimits(**validation)
    consumer = {'contract_version': 'BackupOperatorRequest/1.0', 'configuration': value,
        'configuration_path': str(settings), 'independent_validation_required': True,
        'validation_limits': validation,
        'external_bindings': {str(path.resolve()): worker._digest(path.resolve())
            for path in (settings, Path(verifier.__file__))}}
    def start_or_resume(job=None):
        with reservation.open('a+b') as lease:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if job:
                controller.resume(job, inherited_fds=(lease.fileno(),))
            else:
                job = controller.submit(root, limits=worker.WorkerLimits(**value['worker_limits']),
                    capture_limits=CaptureLimits(**value['capture_limits']),
                    row_limits=InventoryLimits(**value.get('row_limits', {})),
                    reason=value['reason'], consumer=consumer, inherited_fds=(lease.fileno(),), backend=value['backend'])
            return {'job_id': job}
    first = start_or_resume()['job_id']
    try:
        cold = settled(controller, first)
        assert cold['state'] == 'complete', cold
        good = (controller.root/'last-good.json').read_bytes()
        checkpoint('cold-publication', snapshot=cold['publication']['repository_snapshot'])
        store = Checkpoints(repo)
        body = store.load(cold['publication']['repository_snapshot'])
        digest = hashlib.sha256(b'exact opaque old answer').hexdigest()
        name = 'blobs/'+digest[:2]+'/'+digest
        leaf = store.lookup(body['namespace'], name)
        store.close()
        (root/name).rename(tmp_path/'opaque-unavailable')
        completed_invocation(lattice_env, 'new exact question', 'new exact answer')
        (controller.root/'block').write_text('stop after durable capture')
        second = start_or_resume()['job_id']
        home = controller.home(second)
        wait_for(lambda: (home/'prepared-boundary').exists(), seconds=120)
        live = controller.status(second)
        assert live['ownership_held'] and live['latest_durable_checkpoint']
        assert not exclusive_available(root/'maintenance-writer.lock')
        assert not exclusive_available(root/'snapshot-maintenance.lock')
        assert not exclusive_available(reservation)
        assert not exclusive_available(repo.path)
        # Distinct controls and a parent-directory alias still name one native
        # operation domain; direct owners must refuse before preparing work.
        alias = tmp_path/'repository-alias'
        alias.symlink_to(tmp_path, target_is_directory=True)
        contender = Repository(alias/'repo', repo.kit, tmp_path/'other-control', limits=repo.limits)
        other = Checkpoints(contender)
        from lattice.repository_online import create_repository_capture
        from lattice.repository_backup import RepositoryBackups
        from lattice.repository_verification import Scrubber
        def public_contenders():
            selected = (repo.control/'selected.json').read_bytes()
            calls = [
                lambda: other.publish('contender', []),
                lambda: RepositoryBackups(other).import_snapshot('contender', tmp_path/'other-source'),
                lambda: create_repository_capture(other, 'contender', tmp_path/'other-source', reason='contender'),
                lambda: Scrubber(other).step(max_bytes=1024, max_seconds=1),
                lambda: Scrubber(other).recover('contender', max_bytes=1024, max_seconds=1),
                lambda: contender.admit('contender', {}),
            ]
            for call in calls:
                with pytest.raises(BlockingIOError):
                    call()
            assert (repo.control/'selected.json').read_bytes() == selected
        public_contenders()
        # A fresh control performs an actual independently verified raw restore
        # while the capture is held. Recovery reads do not join mutation leases.
        restored = other.restore(cold['publication']['repository_snapshot'], tmp_path/'independent-raw')
        assert restored['restored']
        assert (tmp_path/'independent-raw'/name).read_bytes() == b'exact opaque old answer'
        checkpoint('prepared-public-exclusion-and-independent-recovery', restored=restored)
        staging = Path(live['generation'])
        seal = worker._digest(staging/'lattice.sqlite3')
        manifest = worker._read(staging/'snapshot.json')
        manifest_sha256 = worker._digest(staging/'snapshot.json')
        before_request = (home/'request.json').read_bytes()
        # Real service-store write while bulk work owns source and volume holds.
        foreground = lattice_env['store'].create_project(ProjectCreate(title='during backup', purpose='concurrent write'))
        assert foreground['title'] == 'during backup'
        controller.cancel(second)
        cancelled = settled(controller, second)
        assert cancelled['state'] == 'cancelled', cancelled
        assert (controller.root/'last-good.json').read_bytes() == good
        for path in (root/'maintenance-writer.lock', root/'snapshot-maintenance.lock', reservation, repo.path):
            assert exclusive_available(path), path
        checkpoint('cancelled-durable-boundary', seal=seal, checkpoint=live['latest_durable_checkpoint'])
        (controller.root/'block').rename(controller.root/'block.released')
        (home/'delay-native').write_text('delay first real native admission acknowledgment')
        start_or_resume(second)
        wait_for(lambda: (home/'native-admitted.json').exists(), seconds=120)
        admitted = json.loads((home/'native-admitted.json').read_text())
        tag = admitted['argv'][admitted['argv'].index('--tag')+1]
        snapshots = repo.snapshots(tag)
        assert len(snapshots) == 1
        native_snapshot = snapshots[0]['id']
        if supervisor_loss:
            supervisors[-1].kill()  # Owned synthetic supervisor, never a saved PID.
            supervisors[-1].wait(timeout=10)
            wait_for(lambda: exclusive_available(root/'snapshot-maintenance.lock'), seconds=10)
            orphan = controller.status(second)
            assert not orphan['supervisor_alive'] and orphan['ownership_held']
            assert orphan['state'] == 'orphaned'
            held_paths = (root/'maintenance-writer.lock', reservation,
                repo.path, repo.control/'repository.lock', controller.root/'worker.lock')
            for path in held_paths:
                assert not exclusive_available(path), path
            public_contenders()
            assert contender.dump(leaf['snapshot'], leaf['member']).read_bytes() == b'exact opaque old answer'
            checkpoint('orphan-public-exclusion-and-recovery-read')
            other.close()
            with pytest.raises(RuntimeError, match='ownership'):
                controller.resume(second)
            assert (controller.root/'last-good.json').read_bytes() == good
            checkpoint('native-outlives-supervisor', snapshot=native_snapshot, observed=admitted, status=orphan)
            (home/'native-release').write_text('release owned synthetic native child')
            wait_for(lambda: all(exclusive_available(path) for path in held_paths), seconds=15)
            checkpoint('native-exit-releases-holds', snapshot=native_snapshot)
            # Releasing OS holds does not establish qualified closure of the
            # predecessor's durable accounting or authorize replay. This plain
            # subprocess route has no qualified platform recovery adapter.
            from contextlib import closing
            import sqlite3
            ledger = repo.control/('allocation-capture-'+second)/'ledger.sqlite3'
            def registrations():
                with closing(sqlite3.connect(ledger.as_uri()+'?mode=ro', uri=True)) as db:
                    return db.execute("SELECT k,v FROM state WHERE k>='native:' AND k<'native;' ORDER BY k").fetchall()
            pending_native = registrations()
            assert pending_native
            attempts = sorted(path.name for path in (home/'attempts').iterdir())
            launches = len(supervisors)
            with pytest.raises(OSError, match='qualified production closure provider and independent verifier required'):
                start_or_resume(second)
            assert len(supervisors) == launches
            assert sorted(path.name for path in (home/'attempts').iterdir()) == attempts
            assert registrations() == pending_native
            assert (home/'quiescence-recovery.json').exists()
            assert not (home/'recovered-quiescence-ack.json').exists()
            assert (controller.root/'last-good.json').read_bytes() == good
            assert (home/'request.json').read_bytes() == before_request
            assert [row['id'] for row in repo.snapshots(tag)] == [native_snapshot]
            checkpoint('unqualified-orphan-refused-without-replay', snapshot=native_snapshot,
                retained_registrations=len(pending_native), supervisor_launches=launches)
            return
        other.close()
        (home/'native-release').write_text('release normally supervised native child')
        final = settled(controller, second)
        assert final['state'] == 'complete', final
        assert final['generation'] == str(staging)
        # Success may retire staging. Recover the exact published bytes using
        # fresh controls; the original pre-cancellation seal remains the oracle.
        from contextlib import closing
        recovered = tmp_path/'final-recovered'
        recovery_repo = Repository(repo.path, repo.kit, tmp_path/'final-recovery-control', limits=repo.limits)
        with closing(Checkpoints(recovery_repo)) as recovery_store:
            recovery = assert_recovered_boundary(recovery_store, final['publication']['repository_snapshot'], recovered,
                seal=seal, manifest_sha256=manifest_sha256, conversation=conversation, foreground=foreground['project_id'])
        assert (recovered/name).read_bytes() == b'exact opaque old answer'
        assert (home/'request.json').read_bytes() == before_request
        assert [row['id'] for row in repo.snapshots(tag)] == [native_snapshot]
        assert final['publication']['sealed_epoch'] == manifest['capture']['sealed_epoch']
        store = Checkpoints(repo)
        newer = store.load(final['publication']['repository_snapshot'])
        assert store.lookup(newer['namespace'], name) == leaf
        assert not (staging/name).exists()
        assert newer['semantic_qualification']['source_conclusion']['capture_verified'] is True
        store.close()
        assert operator.protection(controller.root, max_age_seconds=3600)['status'] == 'protected'
        for path in (root/'maintenance-writer.lock', root/'snapshot-maintenance.lock', reservation, repo.path):
            assert exclusive_available(path), path
        checkpoint('warm-exact-resume', snapshot=final['publication']['repository_snapshot'], inherited_leaf=leaf, recovery=recovery, seal=seal)
    finally:
        active = worker._read(controller.root/'active.json')['job_id']
        (controller.home(active)/'native-release').write_text('ensure bounded fixture child exits')
        controller.cancel(active)
        wait_for(lambda: not worker._held(controller.root/'worker.lock'), seconds=15)

