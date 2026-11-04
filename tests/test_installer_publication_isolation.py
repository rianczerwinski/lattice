"""Real fixture-child recovery must never address ambient installation files."""
import ast
import json
from pathlib import Path
import subprocess
import sys

import pytest

from ops import install
from test_installer_publication import publication_seams


CASES = [
    ('test_installer_publication.py', 'test_fresh_operator_recovers_process_death_and_preserves_candidate_work'),
    ('test_installer_local_rollback.py', 'test_parent_death_after_completed_copy_resumes_same_image'),
    ('test_installer_local_rollback.py', 'test_actual_installer_parent_death_recovers_or_preserves_candidate_work'),
]


def embedded_prelude(filename, function):
    source = Path(__file__).with_name(filename).read_text()
    tree = ast.parse(source)
    node = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == function)
    scripts = [node.value for node in ast.walk(node) if isinstance(node, ast.Constant)
               and isinstance(node.value, str) and 'install.DEFAULT_DATA_ROOT=' in node.value]
    assert len(scripts) == 1
    return scripts[0].split('prior=install.PublicationState', 1)[0]


def test_parent_publication_fixture_binds_all_import_time_paths(monkeypatch, tmp_path):
    target = tmp_path / 'candidate'
    publication_seams(monkeypatch, target)
    root = target.parent / 'publication'
    assert install.SHIM == root / '.local/bin/lattice'
    assert install.LAUNCH_AGENTS == root / 'LaunchAgents'
    assert install.CURRENT_LINK == root / 'runtime/current'
    assert install.PREVIOUS_LINK == root / 'runtime/previous'
    assert install.LOG_ROOT == root / 'logs'
    assert install.VERSIONS_ROOT == root / 'runtime/versions'


@pytest.mark.parametrize('filename,function', CASES)
def test_real_fixture_child_early_failure_restores_only_synthetic_paths(tmp_path, filename, function):
    # Run the actual retained test's interpreter prelude, followed by a forced
    # migration failure through real publish_runtime/protected_rollback/restore.
    # Record unlink instead of performing it: a broken fixture is safe to test.
    prelude = embedded_prelude(filename, function)
    observation = r'''
import json
removed=[]
install.sync_directory=lambda path:None
Path.unlink=lambda path,**kwargs:removed.append(str(path))
install.unload_job=lambda _:None
install.run=lambda *args,**kwargs: (_ for _ in ()).throw(AssertionError('unexpected external command'))
install.installed_runtime_version=lambda _: '0.3.1'
def refuse(*args,**kwargs):
    raise RuntimeError('planted pre-publication migration failure')
install.migrate_database_for_publication=refuse
prior=install.PublicationState(None,None,None,None,None,False,False)
try:
    install.publish_runtime(Path(sys.argv[2]),prior=prior)
except RuntimeError as error:
    assert str(error)=='planted pre-publication migration failure'
else:
    raise AssertionError('fault did not reach publication rollback')
print(json.dumps(dict(removed=removed,shim=str(install.SHIM),agents=str(install.LAUNCH_AGENTS),current=str(install.CURRENT_LINK),previous=str(install.PREVIOUS_LINK))))
'''
    root = tmp_path / 'data'
    command = [sys.executable, '-B', '-c', prelude + observation, str(root), str(tmp_path / 'candidate'), 'committed']
    result = subprocess.run(command, cwd=install.SOURCE_ROOT, capture_output=True, timeout=20)
    (tmp_path / 'command.json').write_text(json.dumps(command))
    (tmp_path / 'child.log').write_bytes(result.stdout + result.stderr)
    assert result.returncode == 0, result.stderr.decode()
    actual = json.loads(result.stdout)
    expected = root.parent / 'publication'
    assert actual['shim'] == str(expected / '.local/bin/lattice')
    assert actual['agents'] == str(expected / 'LaunchAgents')
    assert actual['current'] == str(expected / 'runtime/current')
    assert actual['previous'] == str(expected / 'runtime/previous')
    assert set(actual['removed']) == {
        str(expected / '.local/bin/lattice'),
        str(expected / 'LaunchAgents/com.axisvi.lattice.plist'),
        str(expected / 'LaunchAgents/com.axisvi.lattice.backup.plist'),
    }

