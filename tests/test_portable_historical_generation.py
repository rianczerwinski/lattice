"""A new native helper cannot invalidate already-bound historical recovery."""
import hashlib
import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import sys
from types import SimpleNamespace

import pytest

from ops import source_verification


ROOT = Path(__file__).resolve().parents[1]
LEGACY = ROOT/'ops/historical_custody/code'
# Independent oracle: exact source digests in the admitted pre-successor alias.
RETAINED = {
    'custody/custody.py': '20649e282184010b64e0fa56346b7afc247805c1da890d7128817c1f9aad6630',
    'custody/receipt_store.py': '6bdf1ae0e0654f45774303554847a80f77b94243f686292afecf846f50e0d320',
    'custody/snapshot_evidence.py': '222e9058e81df0f13611a8e701896dd4549f3be0f3c9d6efeb2866e78dbf7de3',
    'custody/staging_archive.py': '89c156f7e520f785a7a1e96c25c7e256a32d49145e0f98dbf7babbb9a97a2b03',
    'history.py': '03185d7a8b0c5cc3365947788df864eba4a7acaa986bdf9cc37722f48dd737dd',
    'history_status.py': '9655354966d77c91a1e2010ad3fcfc5502931108fb4ac90aed5392e6d2be93aa',
    'initialization.py': '56d96b8c56416584cb86dc228a362aa127043119b4a7174fc1d92d931dd8e53a',
    'initialize_repository.py': 'de77dabc0d429071240c0b62ff53f036effafbca9509f119e9b4aae63143b52e',
    'storage/storage.py': 'c7bc3e54dfdb95dae35022a467fa737c7c70602f333fab9b479b530fd73b4594',
    'verify_history.py': 'fad613f3b86c9144d8cba1d8a7d5422eed609e1224c4619aee4b3ea758809daf',
}


def retained_generation(root):
    for name, expected in RETAINED.items():
        assert hashlib.sha256((root/name).read_bytes()).hexdigest() == expected, f'retained helper changed: {name}'


def test_admitted_predecessor_bytes_remain_available():
    retained_generation(LEGACY)


def test_in_place_predecessor_repair_is_rejected(tmp_path):
    copy = tmp_path/'legacy'
    shutil.copytree(LEGACY, copy, ignore=shutil.ignore_patterns('__pycache__'))
    with (copy/'initialization.py').open('a') as stream:
        stream.write('\n# A repair still changes the admitted dependency.\n')
    with pytest.raises(AssertionError, match='retained helper changed: initialization.py'):
        retained_generation(copy)


@pytest.mark.parametrize('platform,relative', [('linux', 'portable/register.py'), ('darwin', 'register.py')])
def test_native_source_gate_selects_platform_generation(monkeypatch, platform, relative):
    monkeypatch.delenv('LATTICE_TEST_REGISTRATION_ENTRY', raising=False)
    monkeypatch.setattr(source_verification, 'sys', SimpleNamespace(**{**vars(sys), 'platform': platform}))
    assert source_verification.historical_test_entry() == (LEGACY.parent/relative).resolve()


def test_historical_dependency_binding_tracks_registration_and_code(tmp_path, monkeypatch):
    entry = tmp_path/'register.py'
    entry.write_text('value = 1\n')
    code = tmp_path/'code'
    code.mkdir()
    for name in ('history.py', 'verify_history.py', 'initialization.py'):
        (code/name).write_text('value = 1\n')
    monkeypatch.setenv('LATTICE_TEST_REGISTRATION_ENTRY', str(entry))
    before = source_verification.native_dependency_binding()['historical_helper']
    assert set(before) == {str(entry), *(str(p) for p in code.iterdir())}
    (code/'initialization.py').write_text('value = 2\n')
    after = source_verification.native_dependency_binding()['historical_helper']
    assert before != after
    assert after[str(code/'initialization.py')] == hashlib.sha256(b'value = 2\n').hexdigest()


@pytest.mark.parametrize('kind', ['file', 'directory'])
def test_portable_initializer_preserves_winner_and_publishes_new_names(tmp_path, kind):
    path = LEGACY.parent/'portable/code/initialization.py'
    spec = importlib.util.spec_from_file_location('portable_initializer', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    source, target = tmp_path/'source', tmp_path/'target'
    if kind == 'file':
        source.write_bytes(b'candidate')
        target.write_bytes(b'foreign')
    else:
        source.mkdir()
        target.mkdir()
    foreign = target.stat().st_ino
    with pytest.raises(FileExistsError):
        module.publish_exclusive(source, target)
    assert target.stat().st_ino == foreign and source.exists()
    published = tmp_path/'new-target'
    original = source.stat().st_ino
    module.publish_exclusive(source, published)
    assert published.stat().st_ino == original and not source.exists()


def test_portable_historical_contracts_in_a_fresh_generation_process(tmp_path):
    # The retained and successor helpers use standalone module names. A fresh
    # interpreter prevents their import caches from mixing during conformance.
    environment = dict(os.environ, LATTICE_TEST_REGISTRATION_ENTRY=str(LEGACY.parent/'portable/register.py'))
    environment.pop('LATTICE_TEST_EVIDENCE_ROOT', None)
    command = [sys.executable, '-B', '-m', 'pytest', '-q', '-p', 'no:cacheprovider',
               '-o', 'tmp_path_retention_policy=failed', '--basetemp', str(tmp_path/'portable-fixtures'),
               'tests/test_historical_custody_closure.py', 'tests/test_historical_registration_atomic.py']
    result = subprocess.run(command, cwd=ROOT, env=environment, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, timeout=120)
    assert result.returncode == 0, result.stdout
    assert not (tmp_path/'portable-fixtures').exists() or not any((tmp_path/'portable-fixtures').iterdir())
