"""Reject a drifting release before expensive assurance, and again afterward."""
import subprocess
from pathlib import Path

import pytest

from ops import install, source_verification


@pytest.fixture
def release(tmp_path, monkeypatch):
    root = tmp_path / 'release'
    (root / 'web').mkdir(parents=True)
    asset = root / 'web' / 'bundle.js'
    asset.write_text('committed bundle')
    subprocess.run(['git', 'init', '-q', str(root)], check=True)
    subprocess.run(['git', 'add', '--', 'web/bundle.js'], cwd=root, check=True)
    subprocess.run(['git', '-c', 'core.hooksPath=/dev/null', '-c', 'user.name=Fixture',
                    '-c', 'user.email=fixture@example.invalid', 'commit', '-qm', 'Fixture'],
                   cwd=root, check=True)
    monkeypatch.setattr(install, 'SOURCE_ROOT', root)
    monkeypatch.setattr(install, 'RELEASE_INPUTS', ('web',))
    monkeypatch.setattr(install, 'source_python', lambda: Path('/unused-python'))
    real_run = install.run
    actions = []

    def run(args, **kwargs):
        if args[0] != 'npm':
            return real_run(args, **kwargs)
        actions.append(tuple(args))
        if args == ['npm', 'run', 'build'] and (root / 'drift-on-build').exists():
            asset.write_text('rebuilt bundle differs')

    monkeypatch.setattr(install, 'run', run)

    def python_checks(*args):
        actions.append(('pytest',))
        if (root / 'drift-during-tests').exists():
            asset.write_text('source changed during tests')

    monkeypatch.setattr(source_verification, 'run_pytest', python_checks)
    return root, actions


def test_build_drift_refuses_before_expensive_python_checks(release):
    root, actions = release
    (root / 'drift-on-build').touch()
    with pytest.raises(RuntimeError, match='dirty release inputs'):
        install.verify_source()
    assert ('pytest',) not in actions
    assert ('npm', 'test', '--', '--run') not in actions


def test_reproduced_build_precedes_checks_and_preserves_revision(release):
    root, actions = release
    revision = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip()
    assert install.verify_source() == revision
    assert actions == [('npm', 'run', 'check'), ('npm', 'run', 'build'),
                       ('pytest',), ('npm', 'test', '--', '--run')]


def test_later_source_drift_is_still_refused(release):
    root, actions = release
    (root / 'drift-during-tests').touch()
    with pytest.raises(RuntimeError, match='dirty release inputs'):
        install.verify_source()
    assert ('pytest',) in actions
