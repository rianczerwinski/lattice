"""Private executable dispatchers and the real native maintenance/write seams."""
from pathlib import Path
import ast
import fcntl
import hashlib
import importlib.util
import json
import os
import shlex
import subprocess
import sys
import uuid

import pytest

from lattice import historical_cli as bridge
from lattice.canonical import generated_object
from ops.historical_cli_protection import MARKER, require_unprotected_restore_paths, restore_exclusion

ROOT = Path(__file__).resolve().parents[1]
SOURCE = Path(os.environ.get('LATTICE_HISTORICAL_PUBLICATION_SOURCE',
                             ROOT/'ops/historical_cli_publication.py'))
spec = importlib.util.spec_from_file_location('publication', SOURCE)
publication = importlib.util.module_from_spec(spec)
spec.loader.exec_module(publication)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_legacy_restore_refuses_a_marked_root_through_an_alias(tmp_path):
    repository = tmp_path / 'repository'
    repository.mkdir()
    target = repository / 'not-created' / 'control'
    require_unprotected_restore_paths([None, target])
    # An unreadable or partial marker must still exclude the older writer.
    (repository / MARKER).symlink_to(tmp_path / 'absent-admission')
    alias = tmp_path / 'alias'
    alias.symlink_to(repository, target_is_directory=True)
    for path in (repository, target, alias / 'not-created' / 'control'):
        with pytest.raises(OSError, match='requires its admitted restore owner'):
            require_unprotected_restore_paths([path])
    assert not target.exists()


def test_legacy_restore_exclusion_survives_live_child_and_defers_to_maintenance(tmp_path):
    path = tmp_path / 'maintenance.lock'
    path.write_text('managed lock')
    child = None
    with path.open('rb') as exclusive:
        try:
            with restore_exclusion(path) as borrowed:
                child = subprocess.Popen([sys.executable, '-I', '-B', '-c', 'import sys; sys.stdin.buffer.read(1)'],
                                         stdin=subprocess.PIPE, pass_fds=(borrowed,))
            with pytest.raises(BlockingIOError):
                fcntl.flock(exclusive, fcntl.LOCK_EX | fcntl.LOCK_NB)
            child.communicate(b'x', timeout=5)
            assert child.returncode == 0
            fcntl.flock(exclusive, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with pytest.raises(OSError, match='maintenance is active'):
                with restore_exclusion(path):
                    pytest.fail('legacy restore acquired a competing lease')
        finally:
            if child is not None and child.poll() is None:
                child.kill()
                child.wait(timeout=5)


@pytest.fixture
def case(tmp_path, monkeypatch):
    name = 'historical_owner_'+uuid.uuid4().hex
    spec = importlib.util.spec_from_file_location(name, ROOT/'ops/install.py')
    owner = importlib.util.module_from_spec(spec)
    sys.modules[name] = owner
    spec.loader.exec_module(owner)
    monkeypatch.setattr(owner, 'DEFAULT_DATA_ROOT', tmp_path/'data')
    monkeypatch.setattr(owner, 'SHIM', tmp_path/'lattice')
    monkeypatch.setattr(owner, 'CURRENT_LINK', tmp_path/'current')
    monkeypatch.setattr(owner, 'PREVIOUS_LINK', tmp_path/'previous')
    (tmp_path/'retained-runtime').mkdir()
    owner.CURRENT_LINK.symlink_to(tmp_path/'retained-runtime')
    validator = tmp_path/'validator.py'
    validator.write_bytes(Path(bridge.__file__).read_bytes())
    installer = tmp_path/'install.py'
    text = (ROOT/'ops/install.py').read_text()
    node = next(n for n in ast.parse(text).body if isinstance(n, ast.FunctionDef) and n.name == 'install_links')
    installer.write_text(ast.get_source_segment(text, node)+'\n')
    handoff = {'installer': str(installer), 'validator': str(validator),
               'install_links_sha256': hashlib.sha256(ast.get_source_segment(text, node).encode()).hexdigest(),
               'validator_sha256': sha(validator)}
    ordinary = tmp_path/'ordinary.py'
    ordinary.write_text('import json,sys\nprint(json.dumps(sys.argv[1:]))\n')
    fallback = tmp_path/'fallback'
    fallback.write_text('#!/bin/sh\nexec '+shlex.quote(sys.executable)+' -I -B '+shlex.quote(str(ordinary))+' "$@"\n')
    fallback.chmod(0o755)
    refs = []
    for label in ('before', 'after'):
        home = tmp_path/label
        home.mkdir()
        entry = home/'entry.py'
        entry.write_text('print('+repr(label)+')\n')
        base, overlay = home/'base', home/'overlay'
        base.mkdir(); overlay.mkdir()
        delivery = {'contract_version': 'LatticeHistoricalCLIDelivery/2.0',
                    'entry': str(entry), 'fallback': str(fallback), 'validator': str(validator),
                    'base_package': str(base), 'base_python_members': [],
                    'overlay_package': str(overlay), 'overlay_python_members': [],
                    'python_route': sys.executable, 'axisvi_root': str(tmp_path), 'outport_bin': '/not-executed',
                    'installer_handoff': handoff,
                    'sources': [{'ref': str(p), 'sha256': sha(p)} for p in (entry, fallback, ordinary, validator)]}
        document = home/'delivery.json'
        document.write_text(json.dumps(delivery))
        refs.append({'path': str(document), 'sha256': sha(document)})
    before = bridge.load_delivery(refs[0]['path'], refs[0]['sha256'])
    owner.SHIM.write_bytes(bridge.dispatcher(refs[0]['path'], refs[0]['sha256'], before))
    owner.SHIM.chmod(0o755)
    plan = publication.prepare(bridge, owner.SHIM, *refs)
    return owner, plan, tmp_path


def invoke(shim, *arguments):
    result = subprocess.run([str(shim), *arguments], capture_output=True, text=True, timeout=5)
    assert result.returncode == 0, result.stderr
    return result.stdout


def result_extension(plan, root):
    historical = plan['predecessor']
    before = bridge.load_delivery(historical['path'], historical['sha256'])
    entry = root / 'work result entry'
    entry.write_text('#!/bin/sh\nexec ' + shlex.quote(sys.executable)
                     + ' -I -B -c \'import json,sys; print(json.dumps(["result", *sys.argv[1:]]))\' "$@"\n')
    entry.chmod(0o700)
    handoff = dict(before['installer_handoff'])
    for name in ('installer', 'validator'):
        retained = root / ('result-' + name + '.py')
        retained.write_bytes(Path(handoff[name]).read_bytes())
        handoff[name] = str(retained)
    files = (entry, Path(handoff['installer']), Path(handoff['validator']))
    sources = [{'ref': str(p), 'revision': None, 'sha256': sha(p)} for p in files]
    delivery = {'contract_version': 'LatticeWorkResultCLIDelivery/1.0', 'entry': str(entry),
                'installer_handoff': handoff, 'generated_object': generated_object(
                    kind='lattice-work-result-cli-delivery', schema_name='lattice-work-result-cli-delivery',
                    subject='lattice work result', sources=sources)}
    manifest = root / 'result-delivery.json'
    manifest.write_text(json.dumps(delivery))
    predecessor = {key: historical[key] for key in ('path', 'sha256')}
    successor = {**predecessor, 'work_result': {'path': str(manifest), 'sha256': sha(manifest)}}
    return entry, predecessor, successor


def test_result_only_transition_survives_ordinary_install_and_later_restore_delivery(case):
    owner, plan, root = case
    entry, predecessor, successor = result_extension(plan, root)
    original = owner.SHIM.read_bytes()
    exact_restore = next(line for line in original.splitlines() if line.startswith(b'  restore)'))
    result_plan = publication.prepare(bridge, owner.SHIM, predecessor, successor)
    publication.transition(owner, bridge, result_plan, 'publish')
    bridge_bytes = owner.SHIM.read_bytes()
    assert exact_restore in bridge_bytes.splitlines()
    args = ('work', 'result', 'work id *', '--json')
    assert json.loads(invoke(owner.SHIM, *args)) == ['result', *args]
    for ordinary in (('work',), ('work', 'list'), ('work', 'resultx'), ('work result',), ('status',), ()):
        assert json.loads(invoke(owner.SHIM, *ordinary)) == list(ordinary)
    assert invoke(owner.SHIM, 'restore', '--help') == 'before\n'

    later = root / 'next-runtime'
    later.mkdir()
    previous = owner.CURRENT_LINK.resolve()
    assert owner.install_links(later) == previous
    assert owner.SHIM.read_bytes() == bridge_bytes
    assert owner.CURRENT_LINK.resolve() == later and owner.PREVIOUS_LINK.resolve() == previous
    assert json.loads(invoke(owner.SHIM, *args)) == ['result', *args]

    new_restore = {key: plan['successor'][key] for key in ('path', 'sha256')}
    retained = publication.prepare(bridge, owner.SHIM, successor, new_restore)
    assert retained['successor']['work_result'] == successor['work_result']
    publication.transition(owner, bridge, retained, 'publish')
    assert invoke(owner.SHIM, 'restore', '--help') == 'after\n'
    assert json.loads(invoke(owner.SHIM, *args)) == ['result', *args]
    publication.transition(owner, bridge, retained, 'rollback')
    entry.write_text('damaged result program\n')
    with pytest.raises(ValueError, match='dependency drift'):
        owner.install_links(root / 'would-have-swapped')
    assert owner.CURRENT_LINK.resolve() == later and owner.PREVIOUS_LINK.resolve() == previous
    publication.transition(owner, bridge, result_plan, 'rollback')
    assert owner.SHIM.read_bytes() == original
    assert json.loads(invoke(owner.SHIM, *args)) == list(args)


def test_result_entry_is_bound_before_publication(case):
    owner, plan, root = case
    entry, predecessor, successor = result_extension(plan, root)
    qualified = publication.prepare(bridge, owner.SHIM, predecessor, successor)
    original = owner.SHIM.read_bytes()
    entry.write_text('substituted executable\n')
    with pytest.raises(ValueError, match='dependency drift'):
        publication.transition(owner, bridge, qualified, 'publish')
    assert owner.SHIM.read_bytes() == original
    assert owner.CURRENT_LINK.resolve() == root / 'retained-runtime'


def test_qualified_result_transition_keeps_the_already_installed_restore_after_handoff_source_drift(case):
    owner, original, root = case
    _, predecessor, successor = result_extension(original, root)
    old = bridge.load_delivery(predecessor['path'], predecessor['sha256'])
    previous = owner.SHIM.read_bytes()
    Path(old['installer_handoff']['installer']).write_text('def changed_installer(): pass\n')
    with pytest.raises(ValueError, match='qualified ordinary installer handoff differs'):
        publication.require_handoff(bridge, old)
    plan = publication.prepare(bridge, owner.SHIM, predecessor, successor)
    publication.transition(owner, bridge, plan, 'publish')
    assert invoke(owner.SHIM, 'restore') == 'before\n'
    assert json.loads(invoke(owner.SHIM, 'work', 'result')) == ['result', 'work', 'result']
    publication.transition(owner, bridge, plan, 'rollback')
    assert owner.SHIM.read_bytes() == previous


@pytest.mark.parametrize('predecessor_fault', [None, 'validator', 'installer'])
def test_restore_changing_rollback_verifies_the_retained_handoff(case, predecessor_fault):
    owner, original, root = case
    legacy = original['predecessor']
    delivery = bridge.load_delivery(legacy['path'], legacy['sha256'])
    live_validator = root / 'historical-handoff-validator.py'
    live_validator.write_bytes(Path(delivery['validator']).read_bytes())
    delivery['installer_handoff']['validator'] = str(live_validator)
    if predecessor_fault == 'validator':
        wrong = root / 'other-bound-validator.py'
        wrong.write_text('# Bound to this delivery but never qualified for the handoff.\n')
        delivery['sources'].append({'ref': str(wrong), 'sha256': sha(wrong)})
        delivery['validator'] = str(wrong)
    legacy_path = root / 'legacy-delivery.json'
    legacy_path.write_text(json.dumps(delivery))
    legacy = {'path': str(legacy_path), 'sha256': sha(legacy_path)}
    owner.SHIM.write_bytes(bridge.dispatcher(legacy['path'], legacy['sha256'], delivery))
    _, without_result, with_result = result_extension({'predecessor': legacy}, root)
    result_plan = publication.prepare(bridge, owner.SHIM, without_result, with_result)
    publication.transition(owner, bridge, result_plan, 'publish')
    installed = owner.SHIM.read_bytes()
    live_validator.write_text('# New validator generation.\n')
    successor = {key: original['successor'][key] for key in ('path', 'sha256')}
    if predecessor_fault:
        if predecessor_fault == 'installer':
            Path(delivery['installer_handoff']['installer']).write_text('def install_links(): pass\n')
        with pytest.raises(ValueError, match='qualified ordinary installer handoff differs'):
            publication.prepare(bridge, owner.SHIM, with_result, successor)
        assert owner.SHIM.read_bytes() == installed
        return

    restore_plan = publication.prepare(bridge, owner.SHIM, with_result, successor)
    extension = restore_plan['successor']['work_result']
    assert extension == with_result['work_result']
    del restore_plan['successor']['work_result']
    with pytest.raises(ValueError, match='remove the retained work result reader'):
        publication.transition(owner, bridge, restore_plan, 'publish')
    assert owner.SHIM.read_bytes() == installed
    restore_plan['successor']['work_result'] = extension

    publication.transition(owner, bridge, restore_plan, 'publish')
    assert invoke(owner.SHIM, 'restore') == 'after\n'
    assert json.loads(invoke(owner.SHIM, 'work', 'result')) == ['result', 'work', 'result']
    (root / 'after' / 'entry.py').write_text('raise RuntimeError("broken successor")\n')
    publication.transition(owner, bridge, restore_plan, 'rollback')
    assert owner.SHIM.read_bytes() == installed
    assert invoke(owner.SHIM, 'restore') == 'before\n'
    assert json.loads(invoke(owner.SHIM, 'work', 'result')) == ['result', 'work', 'result']


def test_result_entry_binds_its_client_before_package_initialization(tmp_path):
    root = tmp_path.resolve()
    runtime = root / 'runtime'
    interpreter = runtime / '.venv/bin/python'
    subprocess.run([sys.executable, '-I', '-B', '-m', 'venv', '--without-pip', str(interpreter.parent.parent)],
                   check=True, capture_output=True, timeout=10)
    purelib = subprocess.check_output([str(interpreter), '-I', '-B', '-c',
                                       'import sysconfig; print(sysconfig.get_path("purelib"))'], text=True, timeout=5)
    package = Path(purelib.strip()) / 'lattice'
    package.mkdir()
    init = package / '__init__.py'
    init.write_text('from .client import ORIGIN\n')
    (package / 'client.py').write_text('ORIGIN = "installed"\n')
    (package / 'cli.py').write_text('import json\nfrom . import ORIGIN\ndef main(argv): print(json.dumps([ORIGIN, *argv]))\n')
    manifest = runtime / 'runtime.json'
    manifest.write_text(json.dumps({'module_locations': {'lattice': str(init)}}))
    home = root / 'result'
    overlay = home / 'overlay'
    overlay.mkdir(parents=True)
    for name in ('cumulative_work_cli.py', 'cumulative_work_result.py', 'security.py'):
        (overlay / name).write_text('')
    replacement = overlay / 'client.py'
    replacement.write_text('ORIGIN = "bound-reader"\n')
    binding = home / 'binding.json'
    binding.write_text(json.dumps({'runtime': str(runtime), 'runtime_manifest_sha256': sha(manifest),
                                  'overlay': {path.name: sha(path) for path in overlay.iterdir()}}))
    entry = home / 'entry.py'
    source = Path(os.environ.get('LATTICE_WORK_RESULT_ENTRY_SOURCE', ROOT / 'ops/work_result_cli_entry.py'))
    entry.write_bytes(source.read_bytes())
    command = [str(interpreter), '-I', '-B', str(entry), sha(binding)]
    result = subprocess.run([*command, 'work', 'result', 'prior work', '--json'], capture_output=True, timeout=5)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == ['bound-reader', 'work', 'result', 'prior work', '--json']
    outside = subprocess.run([*command, 'work', 'reserve', 'prior work'], capture_output=True, timeout=5)
    assert outside.returncode == 1 and b'only serves lattice work result' in outside.stderr
    replacement.write_text('ORIGIN = "changed"\n')
    changed = subprocess.run([*command, 'work', 'result', 'prior work'], capture_output=True, timeout=5)
    assert changed.returncode == 1 and b'work result dependency changed' in changed.stderr


def test_publish_retry_rollback_preserve_all_ordinary_routes_and_selectors(case):
    owner, plan, root = case
    before = owner.SHIM.read_bytes()
    ordinary = {args: invoke(owner.SHIM, *args) for args in ((), ('status',), ('routes', '--json'))}
    assert invoke(owner.SHIM, 'restore') == 'before\n'
    assert publication.transition(owner, bridge, plan, 'publish')['disposition'] == 'selected'
    assert publication.transition(owner, bridge, plan, 'publish')['disposition'] == 'already-selected'
    assert invoke(owner.SHIM, 'restore') == 'after\n'
    for args, expected in ordinary.items():
        assert invoke(owner.SHIM, *args) == expected
    assert bridge.retained_dispatcher(owner.SHIM.read_bytes()) == owner.SHIM.read_bytes()
    assert owner.CURRENT_LINK.resolve() == root/'retained-runtime'
    assert not owner.PREVIOUS_LINK.exists()
    assert publication.transition(owner, bridge, plan, 'rollback')['disposition'] == 'selected'
    assert publication.transition(owner, bridge, plan, 'rollback')['disposition'] == 'already-selected'
    assert owner.SHIM.read_bytes() == before
    assert invoke(owner.SHIM, 'restore') == 'before\n'
    assert owner.SHIM.stat().st_mode & 0o777 == 0o755


def test_rollback_does_not_depend_on_broken_successor_code(case):
    owner, plan, root = case
    publication.transition(owner, bridge, plan, 'publish')
    (root/'after/entry.py').write_text("raise RuntimeError('broken new dependency')\n")
    publication.transition(owner, bridge, plan, 'rollback')
    assert invoke(owner.SHIM, 'restore') == 'before\n'


@pytest.mark.parametrize('action', ['publish', 'rollback'])
def test_foreign_current_bytes_are_never_overwritten(case, action):
    owner, plan, _ = case
    owner.SHIM.write_bytes(b'foreign launcher\n')
    with pytest.raises(ValueError, match='foreign launcher bytes'):
        publication.transition(owner, bridge, plan, action)
    assert owner.SHIM.read_bytes() == b'foreign launcher\n'


@pytest.mark.parametrize('label', ['before', 'after'])
def test_changed_dependency_refuses_publish_before_shim_effect(case, label):
    owner, plan, root = case
    before = owner.SHIM.read_bytes()
    (root/label/'entry.py').write_text('changed dependency\n')
    with pytest.raises(ValueError, match='dependency drift'):
        publication.transition(owner, bridge, plan, 'publish')
    assert owner.SHIM.read_bytes() == before


def test_real_native_maintenance_holder_blocks_publication(case):
    owner, plan, _ = case
    before = owner.SHIM.read_bytes()
    with owner.maintenance_lock():
        with pytest.raises(owner.MaintenanceOwned):
            publication.transition(owner, bridge, plan, 'publish')
    assert owner.SHIM.read_bytes() == before


def test_interruption_after_rename_is_recovered_without_republication(case, monkeypatch):
    owner, plan, _ = case
    original = owner.write_atomic
    def after_effect(*args, **kwargs):
        original(*args, **kwargs)
        raise InterruptedError('caller lost after the atomic effect')
    monkeypatch.setattr(owner, 'write_atomic', after_effect)
    with pytest.raises(InterruptedError):
        publication.transition(owner, bridge, plan, 'publish')
    inode = owner.SHIM.stat().st_ino
    monkeypatch.setattr(owner, 'write_atomic', original)
    assert publication.transition(owner, bridge, plan, 'publish')['disposition'] == 'already-selected'
    assert owner.SHIM.stat().st_ino == inode
    publication.transition(owner, bridge, plan, 'rollback')
    assert invoke(owner.SHIM, 'restore') == 'before\n'


def test_changed_ordinary_fallback_is_not_a_cli_only_transition(case):
    owner, plan, root = case
    path = Path(plan['successor']['path'])
    body = json.loads(path.read_bytes())
    other = root/'new-fallback'
    other.write_text('#!/bin/sh\nprintf changed-default\\n\n')
    other.chmod(0o755)
    body['fallback'] = str(other)
    body['sources'].append({'ref': str(other), 'sha256': sha(other)})
    path.write_text(json.dumps(body))
    changed = {'path': str(path), 'sha256': sha(path)}
    with pytest.raises(ValueError, match='changes ordinary routing'):
        publication.prepare(bridge, owner.SHIM, plan['predecessor'], changed)


def test_unsettled_native_maintenance_refuses_publication(case, monkeypatch):
    owner, plan, _ = case
    before = owner.SHIM.read_bytes()
    monkeypatch.setattr(owner, 'read_maintenance_record', lambda: {'phase': 'restoring'})
    with pytest.raises(ValueError, match='active native maintenance'):
        publication.transition(owner, bridge, plan, 'publish')
    assert owner.SHIM.read_bytes() == before


def test_retry_finishes_a_failed_post_rename_directory_sync(case, monkeypatch):
    owner, plan, _ = case
    original = owner.sync_directory
    def failed_sync(path):
        raise InterruptedError('directory synchronization interrupted')
    monkeypatch.setattr(owner, 'sync_directory', failed_sync)
    with pytest.raises(InterruptedError):
        publication.transition(owner, bridge, plan, 'publish')
    assert owner.SHIM.read_bytes() == plan['successor']['dispatcher'].encode()
    calls = []
    def observed_sync(path):
        calls.append(path)
        original(path)
    monkeypatch.setattr(owner, 'sync_directory', observed_sync)
    assert publication.transition(owner, bridge, plan, 'publish')['disposition'] == 'already-selected'
    assert calls == [owner.SHIM.parent]
