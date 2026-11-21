"""Fixture preparation is bounded separately from the recovery assertion."""
from types import SimpleNamespace

import pytest

import test_installer_rehearsal_recovery as fixture


def clock(monkeypatch):
    elapsed = [0.0]

    def advance(_):
        elapsed[0] += 1.0

    monkeypatch.setattr(fixture, 'time', SimpleNamespace(monotonic=lambda: elapsed[0], sleep=advance))
    return elapsed


@pytest.mark.oracle
def test_setup_can_reach_the_marker_after_twenty_seconds(monkeypatch):
    elapsed = clock(monkeypatch)
    marker = SimpleNamespace(exists=lambda: elapsed[0] >= 22.0)
    fixture.wait_for(marker, process=SimpleNamespace(poll=lambda: None), timeout=60)
    assert elapsed[0] == 22.0


@pytest.mark.oracle
def test_dead_parent_is_reported_before_waiting_out_setup(monkeypatch):
    elapsed = clock(monkeypatch)
    with pytest.raises(pytest.fail.Exception, match='exited before boundary.*9'):
        fixture.wait_for(SimpleNamespace(exists=lambda: False), process=SimpleNamespace(poll=lambda: 9), timeout=60)
    assert elapsed[0] == 0.0


@pytest.mark.oracle
def test_missing_marker_still_exhausts_the_preparation_bound(monkeypatch):
    elapsed = clock(monkeypatch)
    with pytest.raises(pytest.fail.Exception, match='did not reach boundary'):
        fixture.wait_for(SimpleNamespace(exists=lambda: False), process=SimpleNamespace(poll=lambda: None), timeout=60)
    assert elapsed[0] == 60.0
