"""Deployment roots survive moving verified installer source."""
import json
from pathlib import Path
import plistlib
import subprocess
import sys

import pytest

from ops import install


def configured(path, root):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(plistlib.dumps({'EnvironmentVariables':{'AXISVI_ROOT':str(root)}}))


def test_existing_workspace_wins_over_exported_source_ancestry(tmp_path):
    source = tmp_path / 'deep/export/source'
    root = tmp_path / 'actual-workspace'
    plist = tmp_path / 'service.plist'
    configured(plist, root)
    assert install.selected_workspace_root(source, {}, service_plist=plist) == root
    assert root != source.parents[2]


def test_explicit_root_remains_an_operator_choice(tmp_path):
    plist = tmp_path / 'service.plist'
    plist.write_bytes(b'not a valid prior plist')
    selected = tmp_path / 'explicit'
    assert install.selected_workspace_root(tmp_path, {'AXISVI_ROOT':str(selected)}, service_plist=plist) == selected
    with pytest.raises(ValueError, match='must name a workspace'):
        install.selected_workspace_root(tmp_path, {'AXISVI_ROOT':''}, service_plist=plist)


def test_first_install_retains_source_fallback(tmp_path):
    source = tmp_path / 'workspace/axis/chariots/lattice'
    assert install.selected_workspace_root(source, {}, service_plist=tmp_path/'absent.plist') == source.parents[2]


def test_old_service_without_declared_root_retains_fallback(tmp_path):
    source = tmp_path / 'workspace/axis/chariots/lattice'
    plist = tmp_path / 'service.plist'
    plist.write_bytes(plistlib.dumps({'EnvironmentVariables':{}}))
    assert install.selected_workspace_root(source, {}, service_plist=plist) == source.parents[2]


@pytest.mark.parametrize('value', ['relative', '', 42])
def test_bad_installed_root_refuses_instead_of_selecting_cwd(tmp_path, value):
    plist = tmp_path / 'service.plist'
    plist.write_bytes(plistlib.dumps({'EnvironmentVariables':{'AXISVI_ROOT':value}}))
    with pytest.raises(ValueError, match='not an absolute workspace'):
        install.selected_workspace_root(tmp_path, {}, service_plist=plist)


def test_malformed_prior_configuration_is_not_absence(tmp_path):
    plist = tmp_path / 'service.plist'
    plist.write_bytes(b'not a plist')
    with pytest.raises(ValueError, match='Cannot resolve the installed workspace'):
        install.selected_workspace_root(tmp_path, {}, service_plist=plist)


def test_actual_exported_module_binds_configured_root_before_publication(tmp_path):
    exported = tmp_path / 'deep/export/source/ops/install.py'
    exported.parent.mkdir(parents=True)
    exported.write_bytes((Path(__file__).parents[1] / 'ops/install.py').read_bytes())
    fixture_home = tmp_path / 'private-user'
    root = tmp_path / 'retained-workspace'
    configured(fixture_home / 'Library/LaunchAgents/com.axisvi.lattice.plist', root)
    code = '''import importlib.util,json,os,sys
from pathlib import Path
Path.home=classmethod(lambda cls:Path(sys.argv[2]))
os.environ.pop('AXISVI_ROOT',None)
spec=importlib.util.spec_from_file_location('exported_installer',sys.argv[1])
module=importlib.util.module_from_spec(spec);sys.modules[spec.name]=module;spec.loader.exec_module(module)
print(json.dumps({'workspace':str(module.AXISVI_ROOT),'source':str(module.SOURCE_ROOT)}))
'''
    result = subprocess.run([sys.executable, '-I', '-B', '-c', code, str(exported), str(fixture_home)],
        capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stderr
    actual = json.loads(result.stdout)
    assert actual['source'] == str(exported.parents[1])
    assert actual['workspace'] == str(root)
