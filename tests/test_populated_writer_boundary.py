"""The native fixture must fit the actual owned-tree contract before dispatch."""
import os

import pytest
from _pytest.tmpdir import TempPathFactory

from integrity_fixtures import scenario
from test_integrity_populated_native import populated_directory


def factory(scope):
    # Exercise pytest's real directory implementation with the same fresh
    # --basetemp used by the parent runner, without launching any backend.
    return TempPathFactory(given_basetemp=scope, retention_count=3,
                           retention_policy='all', trace=lambda *args: None,
                           _ispytest=True)


def test_numbered_pytest_alias_reproduces_native_refusal(tmp_path, monkeypatch):
    with scenario(tmp_path, monkeypatch) as s:
        scope = tmp_path/'fixture'
        s.cat.watch(tmp_path, tree=True)
        root = factory(scope).mktemp('test_real_populated_protected_')
        alias = scope/'test_real_populated_protected_current'
        assert alias.is_symlink() and alias.resolve() == root
        with pytest.raises(RuntimeError, match='active writer redirected/special') as error:
            s.cat.sample()
        assert f'path={alias}' in str(error.value)
        assert 'mode=l' in str(error.value) and 'tree=True' in str(error.value)
        with pytest.raises(RuntimeError, match='reconciliation redirected path'):
            list(s.cat.reconcile())


def test_native_fixture_preparation_is_plain_and_accounted(tmp_path, monkeypatch):
    with scenario(tmp_path, monkeypatch) as s:
        scope = tmp_path/'fixture'
        s.cat.watch(tmp_path, tree=True)
        temp = factory(scope)
        root = populated_directory(temp)
        assert list(scope.iterdir()) == [root], 'native fixture created an unaccounted convenience alias'
        assert root.is_dir() and not root.is_symlink()
        payload = root/'preparation-payload'
        payload.write_bytes(b'x'*32768)
        amount, _ = s.cat.sample()
        assert amount >= 32768, 'native preparation allocation omitted'
        assert s.cat.positive_growth_bytes >= 32768, 'native preparation growth omitted'
        list(s.cat.reconcile())
        assert s.cat.reconciled_generation == s.cat.generation
        s.cat.growth_budget = 1
        with pytest.raises(RuntimeError, match='owned_storage_budget'):
            s.cat.enforce_growth()
        # A second use cannot erase or silently substitute retained evidence.
        with pytest.raises(FileExistsError):
            populated_directory(temp)
        assert payload.read_bytes() == b'x'*32768


@pytest.mark.parametrize('kind', ['inside-alias', 'outside-alias', 'fifo'])
def test_watched_native_tree_keeps_special_and_alias_refusals(tmp_path, monkeypatch, kind):
    with scenario(tmp_path, monkeypatch) as s:
        scope = tmp_path/'fixture'
        s.cat.watch(tmp_path, tree=True)
        root = populated_directory(factory(scope))
        denied = root/'denied'
        if kind == 'fifo':
            os.mkfifo(denied)
        else:
            denied.symlink_to(root if kind == 'inside-alias' else root.parent.parent)
        with pytest.raises(RuntimeError, match='active writer redirected/special') as error:
            s.cat.sample()
        assert f'path={denied}' in str(error.value)
        assert 'tree=True' in str(error.value)


def test_registered_writer_alias_still_refuses(tmp_path, monkeypatch):
    with scenario(tmp_path, monkeypatch) as s:
        writer = tmp_path/'exact-writer'
        s.cat.admit_cohort([writer])
        writer.symlink_to(s.paths['repository'])
        with pytest.raises(RuntimeError, match='active writer redirected/special') as error:
            s.cat.sample()
        assert f'path={writer}' in str(error.value) and 'tree=False' in str(error.value)
