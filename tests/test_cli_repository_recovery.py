"""Ordinary CLI recovery from native custody with planted selection and history."""
from dataclasses import asdict
import json
import os
from pathlib import Path
import selectors
import sqlite3
import subprocess
import sys

import pytest

from lattice import cli, snapshot
from lattice.backup_recovery import discover
from lattice.repository_backup import RepositoryBackups
from lattice.repository_checkpoint import Checkpoints
from lattice.snapshot_repository import Repository, RepositoryLimits
from test_backup_operator import config
from test_snapshot_restore_boundary import pending
from ops.source_verification import native_restic


CHILD = r'''
import json,os,signal,sys
from pathlib import Path
from lattice.snapshot_repository import Repository
original = Repository.__init__
def initialize(self,*args,**kwargs):
    original(self,*args,**kwargs)
    dump = self.dump
    def read(native,member,**options):
        assert member != os.environ.get('FORBIDDEN_MEMBER'), 'completed file downloaded again'
        return dump(native,member,**options)
    self.dump = read
    if os.environ.get('STOP_UNIT'):
        def stop(phase,unit):
            if phase == 'restore-unit':
                print(json.dumps({'completed':unit}),flush=True)
                signal.pause()
        self.fault = stop
Repository.__init__ = initialize
from lattice.cli import main
main(sys.argv[1:])
'''


def test_normal_native_discovery_killed_restore_and_detached_pending(lattice_env, tmp_path, monkeypatch, capsys):
    root = lattice_env['config'].data_root
    conversation, sent = pending(lattice_env)
    with lattice_env['store']._connect() as db:
        pending_bytes = tuple(db.execute('SELECT request_json,request_sha256 FROM conversation_rounds').fetchone())
    diagnostic = root/'model-runs/planted'
    diagnostic.parent.mkdir(exist_ok=True)
    diagnostic.write_bytes(b'older recovery boundary')
    old = snapshot.create_online_snapshot(root, reason='old-seal')
    diagnostic.write_bytes(b'newer recovery boundary')
    new = snapshot.create_online_snapshot(root, reason='new-seal')
    native_limits = RepositoryLimits(command_seconds=40,min_free_bytes=1024)
    repo = Repository.initialize(tmp_path/'repo',tmp_path/'kit',tmp_path/'producer-control',
        binary=native_restic(),limits=native_limits)
    store = Checkpoints(repo)
    # Deliberately upload the older seal last; latest native timestamp/selected
    # is the wrong recovery point. Both generations retain the pending request.
    newer = RepositoryBackups(store).import_snapshot('newer', new)
    older = RepositoryBackups(store).import_snapshot('older', old, baseline=newer['snapshot'])
    store.close()
    operator_path = config(tmp_path,root)
    operator = json.loads(operator_path.read_bytes())
    operator['backend'] = {'kind':'restic-online-v1','repository':str(repo.path),'kit':str(repo.kit),
        'control':str(tmp_path/'recovery-control'),'limits':asdict(native_limits)}
    operator_path.write_text(json.dumps(operator))
    from lattice.snapshot_verification import capture_clock
    new_manifest = json.loads((new/'snapshot.json').read_bytes())
    old_manifest = json.loads((old/'snapshot.json').read_bytes())
    selected = {'path':'restic:'+newer['snapshot'],'repository_snapshot':newer['snapshot'],
        'artifact_id':new_manifest['generated_object']['artifact_id'],**capture_clock(new_manifest['capture'])}
    earlier = {'path':'restic:'+older['snapshot'],**capture_clock(old_manifest['capture'])}
    root.rename(tmp_path/'source-unavailable')
    repo.control.rename(tmp_path/'catalog-unavailable')
    assert not old.exists() and not new.exists()
    monkeypatch.setattr(cli.LatticeConfig,'from_environment',lambda:lattice_env['config'])
    # Causal control: selecting the earliest boundary reaches the independent
    # planted newest-root assertion and must be rejected.
    import lattice.backup_recovery as recovery
    with monkeypatch.context() as patch:
        patch.setattr(recovery,'max',min,raising=False)
        patch.setattr(recovery,'native_candidates',lambda *a,**k:[selected,earlier])
        wrong = discover(source=root,backups=root/'backups',operator=operator)
        with pytest.raises(AssertionError):
            assert wrong['path'] == 'restic:'+newer['snapshot']
        assert wrong['path'] == 'restic:'+older['snapshot']
    destination, raw = tmp_path/'detached', tmp_path/'raw'
    argv = ['restore','--operator-config',str(operator_path),'--to',str(destination),'--raw-to',str(raw),'--json']
    environment = dict(os.environ,LATTICE_DATA_DIR=str(root),STOP_UNIT='1')
    child = subprocess.Popen([sys.executable,'-c',CHILD,*argv],env=environment,
        stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    try:
        with selectors.DefaultSelector() as ready:
            ready.register(child.stdout,selectors.EVENT_READ)
            assert ready.select(90),'ordinary restore never reached durable first unit'
        line = child.stdout.readline()
        assert line,child.stderr.read()
        assert 'completed' in json.loads(line)
        child.kill(); child.communicate(timeout=10)
        assert child.returncode < 0
    finally:
        if child.poll() is None:
            child.kill(); child.communicate(timeout=10)
    # The default ordinary route, not an explicit selection, chose this root.
    assert json.loads((tmp_path/'.raw.repository-restore/request.json').read_bytes())['binding']['snapshot'] == newer['snapshot']
    # Resume pins the exact chosen root, avoiding rediscovery of newer arrivals.
    argv.insert(1, 'restic:'+newer['snapshot'])
    home = tmp_path/'.raw.repository-restore'
    with sqlite3.connect(home/'state.sqlite3') as db:
        name, receipt = db.execute('SELECT path,raw FROM completed').fetchone()
    status = json.loads((home/'status.json').read_bytes())
    assert status['complete_units'] == 1 and status['remaining_units'] > 0
    staged = home/'payload'/name
    original_bytes, inode = staged.read_bytes(),staged.stat().st_ino
    staged.write_bytes(b'corrupt completed output')
    args = cli.parser().parse_args(argv)
    with pytest.raises(OSError,match='completed|differs'):
        args.handler(args)
    assert not destination.exists()
    staged.write_bytes(original_bytes)
    environment.pop('STOP_UNIT')
    environment['FORBIDDEN_MEMBER'] = json.loads(receipt)[2]
    resumed = subprocess.run([sys.executable,'-c',CHILD,*argv],env=environment,capture_output=True,text=True,timeout=150)
    (tmp_path/'cli-resume-evidence.json').write_text(json.dumps({'returncode':resumed.returncode,'stdout':resumed.stdout,'stderr':resumed.stderr}))
    assert resumed.returncode == 0,resumed.stderr
    result = json.loads(resumed.stdout)
    assert result['backend'] == 'restic-online-v1'
    assert result['recovery_boundary']['repository_snapshot'] == newer['snapshot']
    assert result['lattice_detachment_verified'] and result['validation']['restore_verified']
    assert result['materialization']['remaining_units'] == 0
    assert (raw/name).stat().st_ino == inode
    assert (raw/'model-runs/planted').read_bytes() == b'newer recovery boundary'
    with sqlite3.connect(destination/'lattice.sqlite3') as db:
        row = db.execute('SELECT request_json,request_sha256,state FROM conversation_rounds WHERE conversation_id=?',(conversation,)).fetchone()
        assert row[:2] == pending_bytes and row[2] == 'needs_attention'
        assert db.execute("SELECT count(*) FROM attempts WHERE state IN ('leased','running')").fetchone() == (0,)
    from lattice import LatticeConfig,LatticeStore
    from lattice.conversation_service import ConversationService
    restored = LatticeStore(LatticeConfig(data_root=destination,axisvi_root=None))
    service = ConversationService(restored)
    # Preview is a pure admission operation: no provider/service is invoked.
    preview = service.preview(conversation,policy='portable')
    assert not preview['blockers'] and preview['mode'] == 'portable'
    # Native explicit reference must dispatch to RepositoryBackups, not convert
    # restic: into a filesystem snapshot. The causal bypass is observed here.
    bypass_args = cli.parser().parse_args(['restore','restic:'+newer['snapshot'],
        '--operator-config',str(operator_path),'--to',str(tmp_path/'bypass'),'--json'])
    with monkeypatch.context() as patch:
        def bypass(self, reference, raw, destination):
            return cli.restore_snapshot(Path('restic:'+reference),destination)
        patch.setattr(RepositoryBackups,'restore',bypass)
        with pytest.raises((OSError,ValueError)):
            bypass_args.handler(bypass_args)
    assert not (tmp_path/'bypass').exists()
    # The configured verifier budget must survive the ordinary CLI adapter.
    small = {**operator,'row_limits':{'document_bytes':16}}
    low = tmp_path/'low-operator.json'; low.write_text(json.dumps(small))
    low_args = cli.parser().parse_args(['restore','restic:'+newer['snapshot'],'--operator-config',str(low),
        '--to',str(tmp_path/'low'),'--json'])
    with pytest.raises((OSError,ValueError)):
        low_args.handler(low_args)
    assert not (tmp_path/'low').exists()
    # The kit/control entrypoint works independently of an installed scheduler
    # or the producer catalog. Retry the already admitted exact raw operation.
    explicit = ['restore','restic:'+newer['snapshot'],'--to',str(destination),'--raw-to',str(raw),
        '--repository',str(repo.path),'--recovery-kit',str(repo.kit),
        '--recovery-control',str(tmp_path/'recovery-control'),'--operator-config',str(operator_path),'--json']
    assert cli.parser().parse_args(explicit).handler(cli.parser().parse_args(explicit)) == 0
    assert json.loads(capsys.readouterr().out)['source_snapshot'] == 'restic:'+newer['snapshot']
    # Equal independently valid boundary identities cannot be silently ranked.
    with monkeypatch.context() as patch:
        patch.setattr(recovery,'native_candidates',lambda *a,**k:[selected,dict(selected)])
        with pytest.raises(RuntimeError,match='ambiguous equal'):
            discover(source=root,backups=root/'backups',operator=operator)
    # Corrupted cached qualification cannot become discovery authority.
    with recovery.repository_store(source=root,operator=operator) as opened:
        original = opened.db.execute('SELECT raw FROM roots WHERE snapshot=?',(older['snapshot'],)).fetchone()[0]
        corrupt = json.loads(original)
        corrupt['semantic_qualification']['source_conclusion']['sealed_epoch'] = 1
        from lattice.canonical import canonical_bytes
        opened.db.execute('UPDATE roots SET raw=? WHERE snapshot=?',(canonical_bytes(corrupt),older['snapshot']))
        opened.db.commit()
        with pytest.raises((OSError,ValueError),match='cached root differs'):
            discover(source=root,backups=root/'backups',operator=operator,store=opened)
        opened.db.execute('UPDATE roots SET raw=? WHERE snapshot=?',(original,older['snapshot']))
        opened.db.commit()


def test_native_controls_refuse_incomplete_custody_and_unsupported_backend(lattice_env,tmp_path,monkeypatch):
    monkeypatch.setattr(cli.LatticeConfig,'from_environment',lambda:lattice_env['config'])
    for extra in (['--repository',str(tmp_path/'missing')],
                  ['--repository',str(tmp_path/'missing'),'--recovery-kit',str(tmp_path/'kit'),'--recovery-control',str(tmp_path/'control')]):
        args = cli.parser().parse_args(['restore','restic:'+'a'*64,'--to',str(tmp_path/'absent'),*extra])
        with pytest.raises((OSError,ValueError)):
            args.handler(args)
        assert not (tmp_path/'absent').exists()
    from lattice.backup_recovery import repository_store
    with pytest.raises(ValueError,match='unsupported'):
        with repository_store(source=lattice_env['config'].data_root,operator={'backend':{'kind':'unknown'}}):
            pytest.fail('unsupported backend accepted')


@pytest.fixture
def review11_native(lattice_env, tmp_path, monkeypatch):
    """One real native semantic root; no providers or live custody."""
    root = lattice_env['config'].data_root
    diagnostic = root/'model-runs/planted'
    diagnostic.parent.mkdir(exist_ok=True)
    diagnostic.write_bytes(b'root A retained recovery bytes')
    native_limits = RepositoryLimits(command_seconds=40, min_free_bytes=1024)
    repo = Repository.initialize(tmp_path/'repo', tmp_path/'kit', tmp_path/'producer-control',
        binary=native_restic(), limits=native_limits)
    store = Checkpoints(repo)
    saved = snapshot.create_online_snapshot(root, reason='review11-root-A')
    admitted = RepositoryBackups(store).import_snapshot('rootA', saved)
    body = store.load(admitted['snapshot'])
    leaf = store.lookup(body['namespace'], 'model-runs/planted')
    operator_path = config(tmp_path, root)
    operator = json.loads(operator_path.read_bytes())
    operator['backend'] = {'kind':'restic-online-v1', 'repository':str(repo.path), 'kit':str(repo.kit),
        'control':str(tmp_path/'recovery-control'), 'limits':asdict(native_limits)}
    operator_path.write_text(json.dumps(operator))
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda:lattice_env['config'])
    yield root, diagnostic, repo, store, admitted, leaf, operator_path, operator
    store.close()


@pytest.mark.parametrize('health_state', ['corrupt', 'unresolved'])
def test_explicit_cli_recovery_preserves_health_warning_and_byte_authority(
        lattice_env, tmp_path, monkeypatch, capsys, review11_native, health_state):
    from lattice.canonical import canonical_bytes
    from lattice.repository_verification import health
    from lattice.snapshot_repository import atomic, identity
    from lattice.snapshot_verification import verified_repository_baseline
    root, diagnostic, repo, store, admitted, leaf, operator_path, operator = review11_native
    unrelated_file = tmp_path/'unrelated'
    unrelated_file.write_bytes(b'unrelated diagnosed native batch')
    unrelated = repo.admit('unrelated', {'opaque':(unrelated_file, *identity(unrelated_file))})
    record = {'repository_id':repo.repository_id, 'snapshot':unrelated['snapshot']}
    if health_state == 'corrupt':
        record.update(repository_blocked=True, failed_snapshot=unrelated['snapshot'])
        purpose, member, expected = 'health', 'health.json', 'corrupt'
    else:
        record.update(contract_version='LatticeScrubIntent/1.0', checker_sha256='0'*64,
                      check_id='1'*32, byte_count=unrelated_file.stat().st_size)
        purpose, member, expected = 'scrub-intent', 'scrub-intent.json', 'unavailable'
    retained = tmp_path/'retained-health.json'
    atomic(retained, record)
    repo.admit('retainedhealth', {member:(retained, *identity(retained))}, purpose=purpose)
    assert health(store, recovery=True)['state'] == expected
    # The optional recovery policy must not weaken new inheritance admission.
    with pytest.raises(OSError, match='corruption|unresolved scrub'):
        verified_repository_baseline(store, admitted['snapshot'])
    root.rename(tmp_path/'source-unavailable')
    repo.control.rename(tmp_path/'catalog-unavailable')

    def arguments(name):
        return cli.parser().parse_args(['restore', 'restic:'+admitted['snapshot'],
            '--operator-config', str(operator_path), '--to', str(tmp_path/name), '--json'])
    args = arguments('detached')
    assert args.handler(args) == 0
    result = json.loads(capsys.readouterr().out)
    assert result['repository_integrity']['state'] == expected
    assert result['repository_integrity']['warning']
    assert result['source_snapshot'] == 'restic:'+admitted['snapshot']
    assert result['lattice_detachment_verified'] and result['validation']['restore_verified']
    assert (tmp_path/'detached/model-runs/planted').read_bytes() == b'root A retained recovery bytes'
    (tmp_path/'health-cli-result.json').write_text(json.dumps(result))

    # Corrupt delivery of actual target bytes at the native dump boundary must
    # fail independent hashing, even under recovery health admission.
    damaged = tmp_path/'damaged-native-delivery'
    damaged.write_bytes(b'X' * leaf['byte_count'])
    original_dump = Repository.dump
    reached = []
    def corrupt_delivery(self, native, member, **options):
        if (native, member) == (leaf['snapshot'], leaf['member']):
            reached.append((native, member))
            return damaged
        return original_dump(self, native, member, **options)
    with monkeypatch.context() as patch:
        patch.setattr(Repository, 'dump', corrupt_delivery)
        args = arguments('damaged')
        with pytest.raises(OSError, match='differ|mismatch'):
            args.handler(args)
    assert reached and not (tmp_path/'damaged').exists()
    assert not (tmp_path/'.damaged.repository-raw').exists()
    status = json.loads((tmp_path/'..damaged.repository-raw.repository-restore/status.json').read_bytes())
    assert status['phase'] == 'failed' and status['failed_units'] == 1

    # Recovery still requires exact native root authority, not cached claims.
    import lattice.backup_recovery as recovery
    with recovery.repository_store(source=root, operator=operator) as opened:
        original = opened.db.execute('SELECT raw FROM roots WHERE snapshot=?', (admitted['snapshot'],)).fetchone()[0]
        forged = json.loads(original)
        forged['semantic_qualification']['source_conclusion']['sealed_epoch'] = 1
        opened.db.execute('UPDATE roots SET raw=? WHERE snapshot=?', (canonical_bytes(forged), admitted['snapshot']))
        opened.db.commit()
    args = arguments('forged')
    with pytest.raises(OSError, match='cached root differs'):
        args.handler(args)
    assert not (tmp_path/'forged').exists()


def test_unchanged_cli_retry_pins_A_after_newer_B_arrives(
        lattice_env, tmp_path, monkeypatch, review11_native):
    root, diagnostic, repo, store, admitted, leaf, operator_path, operator = review11_native
    # Retain the filesystem source outside discovery: A is exposed once,
    # through native custody, rather than as two equal recovery candidates.
    generation_A, = [path.parent for path in (root/'backups').glob('*/snapshot.json')]
    generation_A.rename(tmp_path/'original-generation-A')
    destination = tmp_path/'detached'
    raw = tmp_path/'.detached.repository-raw'
    home = tmp_path/'..detached.repository-raw.repository-restore'
    argv = ['restore', '--operator-config', str(operator_path), '--to', str(destination), '--json']
    environment = dict(os.environ, LATTICE_DATA_DIR=str(root), STOP_UNIT='1')
    child = subprocess.Popen([sys.executable, '-c', CHILD, *argv], env=environment,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        with selectors.DefaultSelector() as ready:
            ready.register(child.stdout, selectors.EVENT_READ)
            assert ready.select(90), 'ordinary CLI did not reach durable first unit'
        line = child.stdout.readline()
        assert line, child.stderr.read()
        assert 'completed' in json.loads(line)
        child.kill(); out, err = child.communicate(timeout=10)
        assert child.returncode < 0
        (tmp_path/'interruption.json').write_text(json.dumps({'event':json.loads(line), 'returncode':child.returncode,
                                                           'stdout':out, 'stderr':err, 'argv':argv}))
    finally:
        if child.poll() is None:
            child.kill(); child.communicate(timeout=10)
    request_bytes = (home/'request.json').read_bytes()
    assert json.loads(request_bytes)['binding']['snapshot'] == admitted['snapshot']
    with sqlite3.connect(home/'state.sqlite3') as db:
        name, receipt = db.execute('SELECT path,raw FROM completed').fetchone()
        assert db.execute('SELECT count(*) FROM completed').fetchone() == (1,)
    staged = home/'payload'/name
    inode, first_bytes = staged.stat().st_ino, staged.read_bytes()
    diagnostic.write_bytes(b'newer B arrives while A is interrupted')
    saved_B = snapshot.create_online_snapshot(root, reason='review11-root-B')
    newer = RepositoryBackups(store).import_snapshot('rootB', saved_B, baseline=admitted['snapshot'])
    saved_B.rename(tmp_path/'original-generation-B')
    selected = discover(source=root, backups=lattice_env['config'].backups, operator=operator)
    assert selected['path'] == 'restic:'+newer['snapshot']
    # Explicit conflicting selection cannot repurpose this retained operation.
    conflicting = cli.parser().parse_args([argv[0], 'restic:'+newer['snapshot'], *argv[1:]])
    with pytest.raises(OSError, match='resume binding differs'):
        conflicting.handler(conflicting)
    assert (home/'request.json').read_bytes() == request_bytes
    assert staged.stat().st_ino == inode and staged.read_bytes() == first_bytes
    root.rename(tmp_path/'source-unavailable')
    repo.control.rename(tmp_path/'catalog-unavailable')
    environment.pop('STOP_UNIT')
    environment['FORBIDDEN_MEMBER'] = json.loads(receipt)[2]
    # Exactly the original command: no explicit root or extra resume argument.
    resumed = subprocess.run([sys.executable, '-c', CHILD, *argv], env=environment,
        capture_output=True, text=True, timeout=150)
    (tmp_path/'unchanged-retry.json').write_text(json.dumps({'argv':argv, 'returncode':resumed.returncode,
        'stdout':resumed.stdout, 'stderr':resumed.stderr, 'root_A':admitted['snapshot'], 'root_B':newer['snapshot'],
        'first_path':name, 'forbidden_member':environment['FORBIDDEN_MEMBER'], 'first_inode':inode}))
    assert resumed.returncode == 0, resumed.stderr
    result = json.loads(resumed.stdout)
    assert result['source_snapshot'] == 'restic:'+admitted['snapshot']
    assert result['backend'] == 'restic-online-v1'
    assert result['materialization']['complete_units'] == result['materialization']['total_units']
    assert result['materialization']['remaining_units'] == 0
    assert result['lattice_detachment_verified'] and result['validation']['restore_verified']
    assert (raw/name).stat().st_ino == inode and (raw/name).read_bytes() == first_bytes
    assert (raw/'model-runs/planted').read_bytes() == b'root A retained recovery bytes'
    assert (home/'request.json').read_bytes() == request_bytes


@pytest.mark.parametrize('damage', ['noncanonical', 'contract', 'destination', 'operation', 'snapshot', 'redirected'])
def test_retained_native_selector_refuses_invalid_request(tmp_path, damage):
    from lattice.backup_recovery import retained_native_reference
    from lattice.snapshot_repository import atomic
    raw = tmp_path/'raw'
    home = tmp_path/'.raw.repository-restore'
    home.mkdir()
    assert retained_native_reference(raw) is None
    body = {'binding':{'contract_version':'LatticeRepositoryMaterialization/1.0',
        'destination':str(raw), 'operation':str(home), 'snapshot':'a'*64}}
    atomic(home/'request.json', body)
    assert retained_native_reference(raw) == 'restic:'+'a'*64
    if damage == 'noncanonical':
        (home/'request.json').write_text(json.dumps(body, indent=2))
    elif damage == 'redirected':
        (home/'request.json').rename(home/'original-request.json')
        (home/'request.json').symlink_to(home/'original-request.json')
    else:
        field = 'contract_version' if damage == 'contract' else damage
        body['binding'][field] = 'invalid'
        atomic(home/'request.json', body)
    with pytest.raises(OSError):
        retained_native_reference(raw)
