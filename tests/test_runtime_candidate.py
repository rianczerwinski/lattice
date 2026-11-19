"""Candidate assembly never acquires publication or canonical-state authority."""
from pathlib import Path
import sys

import pytest

from ops import install, runtime_candidate


@pytest.fixture
def candidate_builder(monkeypatch, tmp_path):
    source = tmp_path/'source'
    source.mkdir()
    monkeypatch.setattr(install, 'SOURCE_ROOT', source)
    calls = []
    monkeypatch.setattr(install, 'bootstrap_source_imports', lambda: calls.append('imports'))
    monkeypatch.setattr(install, 'verify_source', lambda: calls.append('verified') or 'bound-revision')
    monkeypatch.setattr(install, 'git_revision', lambda _: 'bound-revision')

    def assemble(revision, *, versions_root):
        calls.append((revision, versions_root))
        return versions_root/'native-runtime'

    monkeypatch.setattr(install, 'install_runtime', assemble)
    # These effects are outside this entry's contract, even on macOS.
    def forbidden(*args, **kwargs):
        pytest.fail('candidate build crossed into canonical state or publication')
    for name in ('maintenance_lock', 'recover_maintenance', 'migrate_legacy_data',
                 'selected_scheduled_sources', 'preflight_upgrade_schema',
                 'perform_upgrade', 'install_launchd', 'install_links'):
        monkeypatch.setattr(install, name, forbidden)
    return source, calls


@pytest.mark.parametrize('platform', ['linux', 'darwin'])
def test_candidate_cli_runs_verified_builder_without_publication(candidate_builder, monkeypatch, tmp_path, capsys, platform):
    source, calls = candidate_builder
    versions = tmp_path/'candidates'
    monkeypatch.setattr(sys, 'platform', platform)
    monkeypatch.setattr(sys, 'argv', ['runtime_candidate', '--versions-root', str(versions)])
    runtime_candidate.main()
    assert calls == ['imports', 'verified', ('bound-revision', versions)]
    assert str(versions/'native-runtime') in capsys.readouterr().out
    assert not versions.exists(), 'route test substitutes assembly; it must not touch live state'


@pytest.mark.parametrize('root', ['relative', 'source', 'source/child', '.'])
def test_invalid_candidate_root_refuses_before_source_checks(candidate_builder, tmp_path, root):
    source, calls = candidate_builder
    path = Path('relative') if root == 'relative' else tmp_path/root
    with pytest.raises(ValueError, match='absolute|overlaps'):
        runtime_candidate.build(path)
    assert calls == []


def test_candidate_source_refusal_cannot_reach_assembly(candidate_builder, monkeypatch, tmp_path):
    source, calls = candidate_builder
    def refuse():
        raise RuntimeError('dirty release inputs')
    monkeypatch.setattr(install, 'verify_source', refuse)
    with pytest.raises(RuntimeError, match='dirty release inputs'):
        runtime_candidate.build(tmp_path/'candidates')
    assert calls == ['imports']


def test_candidate_refuses_revision_drift_after_assembly(candidate_builder, monkeypatch, tmp_path):
    source, calls = candidate_builder
    monkeypatch.setattr(install, 'git_revision', lambda _: 'different-revision')
    with pytest.raises(RuntimeError, match='changed during candidate assembly'):
        runtime_candidate.build(tmp_path/'candidates')
    assert calls[-1] == ('bound-revision', tmp_path/'candidates')


def test_candidate_has_no_assurance_bypass(candidate_builder, monkeypatch, tmp_path):
    source, calls = candidate_builder
    monkeypatch.setattr(sys, 'argv', ['runtime_candidate', '--versions-root', str(tmp_path/'candidates'), '--skip-tests'])
    with pytest.raises(SystemExit) as error:
        runtime_candidate.main()
    assert error.value.code == 2
    assert calls == []


def test_uncommitted_archive_cannot_mint_candidate(monkeypatch, tmp_path):
    source = tmp_path/'archive'
    source.mkdir()
    monkeypatch.setattr(install, 'SOURCE_ROOT', source)
    monkeypatch.setattr(install, 'bootstrap_source_imports', lambda: None)
    def forbidden(*args, **kwargs):
        pytest.fail('uncommitted archive reached manifest production')
    monkeypatch.setattr(install, 'install_runtime', forbidden)
    with pytest.raises(RuntimeError, match='not a git repository'):
        runtime_candidate.build(tmp_path/'candidates')
