"""The absolute installed source entry must not import another editable tree."""
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


@pytest.fixture
def source_entry(tmp_path):
    source = tmp_path/'selected-source'
    other = tmp_path/'other-editable-source'
    (source/'ops').mkdir(parents=True)
    (source/'lattice').mkdir()
    (other/'lattice').mkdir(parents=True)
    shutil.copyfile(Path(__file__).parents[1]/'ops/install.py', source/'ops/install.py')
    (source/'lattice/__init__.py').write_text("print('SELECTED_FROZEN_PACKAGE')\n")
    (other/'lattice/__init__.py').write_text("print('UNSELECTED_EDITABLE_PACKAGE')\n")
    (source/'.venv').symlink_to(Path(sys.prefix).resolve(), target_is_directory=True)
    environment = dict(os.environ, PYTHONPATH=os.pathsep.join([str(other),str(source)]),
        PYTHONDONTWRITEBYTECODE='1')
    return source/'ops/install.py', environment


@pytest.mark.regression
def test_absolute_installer_selects_frozen_package_before_help_or_mutation(source_entry, tmp_path):
    entry, environment = source_entry
    result = subprocess.run([sys.executable,'-B',str(entry),'--help'], cwd=tmp_path,
        env=environment, capture_output=True, text=True, timeout=15)
    assert result.returncode == 0, result.stderr
    assert 'SELECTED_FROZEN_PACKAGE' in result.stdout
    assert 'UNSELECTED_EDITABLE_PACKAGE' not in result.stdout
    assert 'usage:' in result.stdout


@pytest.mark.contract
def test_installer_refuses_a_preloaded_foreign_package_before_main(source_entry, tmp_path):
    entry, environment = source_entry
    script = "import lattice,runpy,sys;sys.argv=[sys.argv[1],'--help'];runpy.run_path(sys.argv[0],run_name='__main__')"
    result = subprocess.run([sys.executable,'-B','-c',script,str(entry)], cwd=tmp_path,
        env=environment, capture_output=True, text=True, timeout=15)
    assert result.returncode != 0
    assert 'installer imported Lattice outside its selected source checkout' in result.stderr
    assert 'SELECTED_FROZEN_PACKAGE' not in result.stdout
    assert 'usage:' not in result.stdout
