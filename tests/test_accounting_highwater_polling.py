"""Unchanged highwater checks cannot create a durable write convoy."""
import json
import pytest
from integrity_fixtures import scenario


def test_poll_unchanged_anonymous_highwater_is_read_only(tmp_path,monkeypatch):
    with scenario(tmp_path,monkeypatch) as s:
        cat=s.cat
        before=cat.db.total_changes
        for _ in range(20):cat.enforce_growth(0)
        assert cat.db.total_changes==before,'unchanged highwater poll wrote catalog rows'
        assert not cat.db.in_transaction
        cat.enforce_growth(4096)
        assert json.loads(cat.get('sa:anonymous_highwater'))==4096
        raised=cat.db.total_changes
        for value in [4096,0,2048]:cat.enforce_growth(value)
        assert cat.db.total_changes==raised,'lower anonymous sample rewrote highwater'
        assert cat.positive_growth_bytes>=4096
        cat.growth_budget=4095
        with pytest.raises(RuntimeError,match='owned_storage_budget'):cat.enforce_growth(0)
        assert cat.db.total_changes==raised,'refusal rewrote unchanged accounting'
