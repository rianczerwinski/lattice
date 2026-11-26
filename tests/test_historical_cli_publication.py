"""Private executable dispatchers and the real native maintenance/write seams."""
from pathlib import Path
import ast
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

ROOT = Path(__file__).resolve().parents[1]
SOURCE = Path(os.environ.get('LATTICE_HISTORICAL_PUBLICATION_SOURCE',
                             ROOT/'ops/historical_cli_publication.py'))
spec = importlib.util.spec_from_file_location('publication', SOURCE)
publication = importlib.util.module_from_spec(spec)
spec.loader.exec_module(publication)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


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
