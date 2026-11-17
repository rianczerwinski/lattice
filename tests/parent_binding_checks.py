"""Original parent/mechanics regression with explicit composition path parameters."""
from pathlib import Path
import os,shutil
import pytest
import evidence,validator
HOME=Path(os.environ['LATTICE_COMBINED_SOURCE']).resolve(strict=True)
LEGACY_MANIFEST=Path(os.environ['LATTICE_LEGACY_MANIFEST']).resolve(strict=True)
FROZEN_CUSTODY=Path(os.environ['LATTICE_FROZEN_CUSTODY']).resolve(strict=True)
NAMES=('common','oracles','runner','roles','instrument')

def test_parent_binding_and_changed_mechanics(tmp_path):
    manifest=evidence.read(HOME/'reviewed-source-bindings.json')
    assert manifest['parent_commit']['revision']=='77fdfa822ce897a1a0bbdef662d303ae10b8daf6'
    for relative,digest in manifest['parent_commit']['paths'].items():
        assert evidence.sha(HOME/'parent-source'/relative)==digest
    old=evidence.read(LEGACY_MANIFEST)
    assert manifest['packet']['source/runner/runner.py']!=old['packet']['source/runner/runner.py']
    assert all(manifest['packet']['source/runner/'+name+'.py']==old['packet']['source/runner/'+name+'.py'] for name in NAMES if name!='runner')
    assert manifest['packet']['source/lattice/restore_custody.py']==manifest['parent_commit']['paths']['lattice/restore_custody.py']
    assert evidence.sha(HOME/'reviewed-source-bindings.json')==validator.WRITER_BINDINGS_SHA
    package=tmp_path/'lattice';package.mkdir()
    for relative,digest in manifest['packet'].items():
        if not relative.startswith('source/lattice/'):continue
        name=Path(relative).name
        candidates=(HOME/relative,)  # Final composed package only.
        source=next(p for p in candidates if p.is_file() and evidence.sha(p)==digest)
        shutil.copyfile(source,package/name)
    validator.reviewed_sources(package,evidence.ref(HOME/'reviewed-source-bindings.json'))
    shutil.copyfile(FROZEN_CUSTODY,package/'restore_custody.py')
    with pytest.raises(OSError,match='reviewed supported writer fence differs'):
        validator.reviewed_sources(package,evidence.ref(HOME/'reviewed-source-bindings.json'))
