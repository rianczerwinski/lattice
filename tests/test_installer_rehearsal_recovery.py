"""Real local processes lose parents; independent rows/files and inodes survive.

No production state, service operations, network or provider calls participate.
"""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

import pytest

from lattice.canonical import canonical_bytes
from lattice import LatticeConfig, LatticeStore
from lattice.migration_permit import PreparationLimits, preparation_scope
from lattice.snapshot import create_online_snapshot
from lattice.runtime_attestation import tree_inventory
from ops import install, installer_rehearsal
from test_migration_permit import candidate, setup, snapshot


CRASH = '''import json,os,sys
from pathlib import Path
from ops import install
from lattice.migration_permit import PreparationLimits,preparation_scope
target,saved,home,canonical=map(Path,sys.argv[1:5])
boundary=sys.argv[5]
install.DEFAULT_DATA_ROOT=canonical
original=install.write_atomic
def write(path,raw,**kwargs):
 original(path,raw,**kwargs)
 if path==home/'checkpoint.json':
  state=json.loads(raw)
  if boundary in ('restore','baseline') and boundary in state['completed']:
   os._exit(73)
  if boundary=='uncertain' and state['active']=='migration':
   os._exit(73)
 if boundary=='migration-return' and path==home/'migration.json':
  os._exit(73)
install.write_atomic=write
with preparation_scope(PreparationLimits()):
 install.qualify_candidate_migration(target,saved,evidence=home)
'''


def crash(target, saved, home, canonical, boundary):
    result = subprocess.run([sys.executable, '-B', '-c', CRASH, str(target), str(saved),
        str(home), str(canonical), boundary], cwd=install.SOURCE_ROOT,
        env={**os.environ, 'PYTHONPATH': str(install.SOURCE_ROOT)}, capture_output=True, timeout=60)
    assert result.returncode == 73, (result.stdout, result.stderr)


def qualify(target, saved, home):
    with preparation_scope(PreparationLimits()):
        return install.qualify_candidate_migration(target, saved, evidence=home)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_preflight_ignores_contaminated_python_environment(candidate, monkeypatch, tmp_path):
    target = candidate
    monkeypatch.setenv('PYTHONPATH', str(install.SOURCE_ROOT))
    plain = subprocess.run([str(target/'.venv/bin/python'), '-B', '-c',
        'import lattice.store; print(lattice.store.__file__)'], cwd=target,
        capture_output=True, text=True, check=True)
    assert Path(plain.stdout.strip()).resolve() == install.SOURCE_ROOT/'lattice/store.py'
    observed = install.preflight_candidate_imports(target)
    assert observed['modules']['store'] == str(target/'package/lattice/store.py')
    monkeypatch.setenv('PYTHONHOME', str(tmp_path/'nonexistent-python-home'))
    assert install.preflight_candidate_imports(target) == observed
    assert install.probe_runtime(target) == {'lattice': str(target/'package/lattice/__init__.py')}
    assert install.canonical_runtime_manifest({'z': 1}, target/'.venv/bin/python') == b'{"z":1}'


def test_wrong_import_refuses_before_restore(setup, monkeypatch, tmp_path):
    env, target = setup
    saved = snapshot(env['config'].data_root)
    original = install.candidate_python
    monkeypatch.setenv('PYTHONPATH', str(install.SOURCE_ROOT))
    monkeypatch.setattr(install, 'candidate_python', lambda *args: [v for v in original(*args) if v != '-I'])
    monkeypatch.setattr(installer_rehearsal, 'restore_snapshot',
        lambda *_args, **_kwargs: pytest.fail('wrong module reached expensive restore'))
    home = tmp_path/'rehearsal'
    with pytest.raises(install.RollbackSnapshotStale, match='candidate import binding differs'):
        qualify(target, saved, home)
    assert not (home/'data').exists()


@pytest.mark.parametrize('online', [False, True])
@pytest.mark.parametrize('boundary', ['restore', 'baseline', 'migration-return'])
def test_parent_death_resumes_without_repeating_completed_stages(setup, tmp_path, monkeypatch, online, boundary):
    env, target = setup
    source = env['config'].data_root
    saved = create_online_snapshot(source, reason='recovery-fixture') if online else snapshot(source)
    home = tmp_path/'rehearsal'
    crash(target, saved, home, source, boundary)
    root = home/'data'
    identity = (root.stat().st_ino, (root/'lattice.sqlite3').stat().st_ino)
    restore_hash = digest(home/'restore.json')
    baseline = json.loads((home/'baseline.json').read_bytes()) if boundary != 'restore' else None
    monkeypatch.setattr(installer_rehearsal, 'restore_snapshot',
        lambda *_args, **_kwargs: pytest.fail('completed restore was repeated'))
    if baseline is not None:
        monkeypatch.setattr(installer_rehearsal.Preservation, 'capture',
            lambda *_args, **_kwargs: pytest.fail('completed preservation capture was repeated'))
    if boundary == 'migration-return':
        monkeypatch.setattr(install, 'rehearse_candidate_initialization',
            lambda *_args, **_kwargs: pytest.fail('completed native migration was redispatched'))
    result = qualify(target, saved, home)
    assert result == home/'verification.json'
    assert identity == (root.stat().st_ino, (root/'lattice.sqlite3').stat().st_ino)
    assert digest(home/'restore.json') == restore_hash
    if baseline is not None:
        assert digest(Path(baseline['path'])) == baseline['sha256']
    checkpoint = json.loads((home/'checkpoint.json').read_bytes())
    assert set(checkpoint['completed']) == set(installer_rehearsal.STAGES)
    assert checkpoint['active'] is None
    status = json.loads((home/'status.json').read_bytes())
    assert status['phase'] == 'complete' and status['remaining'] == []
    receipt_hash = digest(result)
    assert qualify(target, saved, home) == result
    assert digest(result) == receipt_hash, 'resumption must reuse the immutable generation'


def test_uncertain_migration_never_redispatched(setup, tmp_path, monkeypatch):
    env, target = setup
    saved = snapshot(env['config'].data_root)
    home = tmp_path/'rehearsal'
    crash(target, saved, home, env['config'].data_root, 'uncertain')
    baseline = json.loads((home/'baseline.json').read_bytes())
    monkeypatch.setattr(install, 'rehearse_candidate_initialization',
        lambda *_args, **_kwargs: pytest.fail('uncertain migration was redispatched'))
    with pytest.raises(install.RollbackSnapshotStale, match='never redispatched'):
        qualify(target, saved, home)
    assert (home/'data/lattice.sqlite3').exists()
    assert digest(Path(baseline['path'])) == baseline['sha256']


@pytest.mark.parametrize('fault', ['candidate', 'snapshot', 'limits', 'baseline', 'row', 'file', 'destination', 'native-command', 'native-grant'])
def test_stale_or_corrupt_rehearsal_refuses_reuse(setup, tmp_path, fault):
    env, target = setup
    source = env['config'].data_root
    blob = env['store'].blobs.put(b'immutable recovery control')
    saved = snapshot(source)
    home = tmp_path/'rehearsal'
    qualify(target, saved, home)
    receipt_hash = digest(home/'verification.json')
    if fault == 'candidate':
        path = target/'package/lattice/store.py'
        path.write_bytes(path.read_bytes()+b'\n# changed candidate\n')
    elif fault == 'snapshot':
        path = saved/'lattice.sqlite3.gz'
        path.write_bytes(path.read_bytes()+b'corrupt')
    elif fault == 'baseline':
        path = Path(json.loads((home/'baseline.json').read_bytes())['path'])
        path.write_bytes(path.read_bytes()+b'corrupt')
    elif fault == 'row':
        access = object.__new__(LatticeStore)
        access.config = LatticeConfig(data_root=home/'data', axisvi_root=None)
        with access._connect() as db:
            db.create_function('lattice_replaying', 0, lambda: 1)
            db.execute("UPDATE projects SET title='unexpected rewrite'")
            db.commit()
    elif fault == 'file':
        path = home/'data/blobs'/blob[:2]/blob
        path.write_bytes(path.read_bytes()+b'corrupt')
    elif fault == 'destination':
        (home/'data').rename(home/'retained-original')
        shutil.copytree(home/'retained-original', home/'data')
    elif fault.startswith('native-'):
        path = home/('initialization-'+fault.removeprefix('native-')+'.json')
        path.write_bytes(path.read_bytes()+b' ')
    limits = PreparationLimits(seconds=601) if fault == 'limits' else PreparationLimits()
    with preparation_scope(limits), pytest.raises((OSError, RuntimeError)):
        install.qualify_candidate_migration(target, saved, evidence=home)
    assert digest(home/'verification.json') == receipt_hash


def test_corruption_before_baseline_cannot_be_admitted(setup, tmp_path):
    env, target = setup
    blob = env['store'].blobs.put(b'pre-baseline recovery control')
    saved = snapshot(env['config'].data_root)
    home = tmp_path/'rehearsal'
    crash(target, saved, home, env['config'].data_root, 'restore')
    path = home/'data/blobs'/blob[:2]/blob
    path.write_bytes(path.read_bytes()+b'corrupt')
    with pytest.raises(OSError, match='disagrees with its inventory'):
        qualify(target, saved, home)
    assert not (home/'baseline.json').exists()


def wait_for(path, *, process=None, timeout=20):
    deadline = time.monotonic()+timeout
    while not path.exists():
        if process is not None and (code := process.poll()) is not None:
            pytest.fail(f'local child exited before boundary ({code}): {path}')
        if time.monotonic() >= deadline:
            pytest.fail('local child did not reach boundary: '+str(path))
        time.sleep(0.05)


def test_surviving_native_child_excludes_recovery_after_parent_kill(setup, tmp_path):
    env, target = setup
    ready, release = tmp_path/'native-ready', tmp_path/'native-release'
    path = target/'package/lattice/store.py'
    # The child pauses after the real permit and schema initialization, while
    # still inside Store's transaction. No installed/live code is touched.
    source = path.read_text()
    path.write_text(source+f'''
_fixture_initialize = LatticeStore._initialize_schema
def _fixture_pause(self, *args, **kwargs):
    import time
    from pathlib import Path
    result = _fixture_initialize(self, *args, **kwargs)
    Path({str(ready)!r}).write_text('real initialization reached')
    deadline = time.monotonic()+20
    while not Path({str(release)!r}).exists():
        if time.monotonic() >= deadline:
            raise RuntimeError('fixture release timeout')
        time.sleep(0.05)
    return result
LatticeStore._initialize_schema = _fixture_pause
''')
    manifest_path = target/'runtime.json'
    manifest = json.loads(manifest_path.read_bytes())
    manifest['source_trees'] = {'lattice': tree_inventory(path.parent)}
    manifest_path.write_bytes(canonical_bytes(manifest))
    saved = snapshot(env['config'].data_root)
    home = tmp_path/'rehearsal'
    with (tmp_path/'parent.log').open('wb') as log:
        process = subprocess.Popen([sys.executable, '-B', '-c', CRASH, str(target), str(saved),
            str(home), str(env['config'].data_root), 'never'], cwd=install.SOURCE_ROOT,
            env={**os.environ, 'PYTHONPATH': str(install.SOURCE_ROOT)}, stdout=log, stderr=log)
        try:
            # Includes restore and baseline preparation, like crash() above.
            # The recovery exclusion assertion begins only after this marker.
            wait_for(ready, process=process, timeout=60)
            process.kill()
            process.wait(timeout=5)
            with pytest.raises(BlockingIOError, match='surviving migration'):
                qualify(target, saved, home)
        finally:
            release.write_text('release the owned local child')
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
    wait_for(home/'initialization-complete.json')
    # Completion is written before exit; wait for the inherited lock to close,
    # without guessing whether an orphaned PID still names our child.
    deadline = time.monotonic()+10
    while True:
        try:
            result = qualify(target, saved, home)
            break
        except BlockingIOError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.05)
    assert result == home/'verification.json'
