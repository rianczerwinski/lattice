"""Real disk-backed qualifier: permit caches, preserve source/membership gates."""
import importlib.util
import marshal
from pathlib import Path
import py_compile
import sys
import pytest
from lattice.migration_permit import PreparationLimits
from ops import install


def compile_local_cache(source, *, optimize=0, invalidation_mode=None):
    name = Path(importlib.util.cache_from_source(str(source), optimization='' if optimize == 0 else str(optimize))).name
    cache = source.parent / '__pycache__' / name
    cache.parent.mkdir(exist_ok=True)
    py_compile.compile(str(source), cfile=str(cache), doraise=True, optimize=optimize, invalidation_mode=invalidation_mode)
    return cache


@pytest.fixture
def qualified(tmp_path):
    home = tmp_path.resolve()
    root = home/'package'
    root.mkdir()
    source = root/'module.py'
    source.write_text('"doc"\nVALUE = 1\nassert VALUE\n')
    inputs = install.QualifiedInputs(limits=PreparationLimits(), home=home/'inputs')
    inputs.tree(root)
    try:
        yield inputs, root, source
    finally:
        inputs.close()


def test_startup_caches_do_not_change_baseline(qualified):
    inputs, _, source = qualified
    baseline = inputs.db.execute('SELECT * FROM baseline ORDER BY path').fetchall()
    for mode in py_compile.PycInvalidationMode:
        for optimize in (0, 1, 2):
            compile_local_cache(source, optimize=optimize, invalidation_mode=mode)
            inputs.verify()
    assert inputs.db.execute('SELECT * FROM baseline ORDER BY path').fetchall() == baseline


@pytest.mark.parametrize('fault', ['changed-source', 'missing-source', 'new-code', 'orphan', 'unrelated',
                                  'redirect-file', 'redirect-directory', 'payload', 'trailing', 'tag', 'legacy'])
def test_noncache_changes_still_refuse(qualified, fault):
    inputs, root, source = qualified
    cache = compile_local_cache(source)
    if fault == 'changed-source':
        source.write_text(source.read_text().replace('VALUE = 1', 'VALUE = 2'))
    elif fault == 'missing-source':
        source.rename(root.parent/'removed.py')
    elif fault == 'new-code':
        (root/'new.py').write_text('VALUE = 9\n')
    elif fault == 'orphan':
        cache.with_name(cache.name.replace('module.', 'orphan.')).write_bytes(cache.read_bytes())
    elif fault == 'unrelated':
        (cache.parent/'unrelated.txt').write_text('not a cache')
    elif fault == 'redirect-file':
        moved = root.parent/'outside.pyc'
        cache.rename(moved)
        cache.symlink_to(moved)
    elif fault == 'redirect-directory':
        moved = root.parent/'outside'
        cache.parent.rename(moved)
        cache.parent.symlink_to(moved, target_is_directory=True)
    elif fault == 'payload':
        cache.write_bytes(cache.read_bytes()[:16]+marshal.dumps(compile('VALUE = 99\n', str(source), 'exec')))
    elif fault == 'trailing':
        cache.write_bytes(cache.read_bytes()+b'unrelated')
    elif fault == 'tag':
        cache.with_name('module.cpython-999.pyc').write_bytes(cache.read_bytes())
    else:
        (root/'module.pyc').write_bytes(cache.read_bytes())
    with pytest.raises((RuntimeError, OSError)):
        inputs.verify()


def test_empty_cache_directory_requires_bound_source(qualified):
    inputs, root, _ = qualified
    (root/'__pycache__').mkdir()
    inputs.verify()


def test_existing_valid_cache_at_first_qualification(tmp_path):
    root = tmp_path.resolve()/'package'
    root.mkdir()
    source = root/'module.py'
    source.write_text('VALUE = 1\n')
    compile_local_cache(source)
    inputs = install.QualifiedInputs(limits=PreparationLimits(), home=root.parent/'inputs')
    try:
        inputs.tree(root)
        inputs.verify()
        assert inputs.db.execute('SELECT count(*) FROM baseline').fetchone()[0] == 2
    finally:
        inputs.close()


@pytest.mark.parametrize('name', ['module.py', 'with.dot.py'])
def test_local_cache_validation_does_not_follow_validator_cache_prefix(tmp_path, monkeypatch, name):
    monkeypatch.setattr(sys, 'pycache_prefix', str(tmp_path / 'ambient-cache'))
    root = tmp_path / 'package'
    root.mkdir()
    source = root / name
    source.write_text('VALUE = 1\n')
    cache = compile_local_cache(source)
    assert cache.parent == root / '__pycache__'
    assert not cache.is_relative_to(Path(sys.pycache_prefix))
    inputs = install.QualifiedInputs(limits=PreparationLimits(), home=tmp_path / 'inputs')
    try:
        inputs.tree(root)
        inputs.verify()
    finally:
        inputs.close()
