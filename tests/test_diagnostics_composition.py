"""Historical evidence and selected preparation resources share one assessor."""
from dataclasses import replace
from contextlib import closing
from pathlib import Path
import json
import sqlite3

import pytest

from lattice import LatticeConfig, LatticeStore, diagnostics, snapshot, snapshot_verification as verifier
from lattice.contracts import ProjectCreate
from lattice.migration_permit import PreparationDeferred, PreparationLimits, preparation_scope
from lattice.snapshot_index import InventoryLimits, SnapshotIndex, current_resources
from test_snapshot_active import provider
from test_cli_activation_root51 import test_doctor_restored_terminal_legacy_keeps_raw_validation as exercise_terminal_legacy


@pytest.fixture
def restored(lattice_env, tmp_path):
    _, journal, expected, _ = provider(lattice_env)
    (journal/'start.json').write_text(json.dumps({'event': 'start', 'invocation_id': journal.name}))
    (journal/'progress.jsonl').write_bytes(b'{"unfinished":')
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='diagnostic-composition')
    destination = tmp_path/'restored'
    snapshot.restore_snapshot(saved, destination)
    store = LatticeStore(LatticeConfig(data_root=destination, axisvi_root=None))
    store.create_project(ProjectCreate(title='Later work', purpose='historical evidence survives extension'))
    return destination


def test_historical_selected_limits_and_disk_membership(restored, monkeypatch):
    limits = InventoryLimits(document_bytes=2*1024*1024, row_bytes=128*1024, path_bytes=2048, path_depth=128)
    selected = PreparationLimits(spool_bytes=32*1024*1024, row_bytes=limits.document_bytes, seconds=30)
    real_validate = verifier.HistoricalReceipts.validate
    real_runs = diagnostics._assess_model_runs
    calls = []

    def validate(history):
        job = current_resources()
        assert history.current.in_transaction
        assert history.limits == verifier.ValidationLimits(**vars(limits), spool_bytes=selected.spool_bytes)
        assert history.spool.job is job
        assert Path(history.temporary).is_relative_to(job.directory)
        assert any(path.name == 'history.sqlite3' for path in job.paths)
        calls.append('history')
        return real_validate(history)

    def runs(root, **kwargs):
        membership = kwargs['historical_journals']
        assert isinstance(membership, sqlite3.Connection)
        assert membership.execute('SELECT count(*) FROM diagnostic_journals').fetchone() == (1,)
        assert membership.execute('SELECT count(*) FROM diagnostic_refs').fetchone()[0] > 0
        calls.append('disk-membership')
        return real_runs(root, **kwargs)

    monkeypatch.setattr(verifier.HistoricalReceipts, 'validate', validate)
    monkeypatch.setattr(diagnostics, '_assess_model_runs', runs)
    with preparation_scope(selected):
        job = current_resources()
        result = diagnostics.assess_data_root(restored, limits=limits)
        assert result['model_runs']['historical_diagnostic_count'] == 1
        assert job.opened == job.closed and not job.paths
    assert calls == ['history', 'disk-membership']


def test_selected_historical_stream_row_limit_is_enforced(restored):
    # The SQL documents remain admitted. Only historical JSONL stream rows
    # exceed this limit, so resetting the verifier to defaults would pass.
    limits = InventoryLimits(row_bytes=1)
    assert diagnostics.assess_data_root(restored)['model_runs']['historical_diagnostic_count'] == 1
    # Isolate the real historical consumer before another downstream receipt
    # parser can independently refuse the same tiny budget for another reason.
    with SnapshotIndex(limits=limits) as index, closing(diagnostics._connect_read_only(restored/'lattice.sqlite3')) as connection:
        diagnostics._begin_read_snapshot(connection)
        with pytest.raises(verifier.SnapshotValidationError, match='stream row resource limit/LF'):
            diagnostics._historical_journals(connection, restored, index.connection, limits=limits)
    with pytest.raises(verifier.SnapshotValidationError, match='stream row resource limit/LF'):
        diagnostics.assess_data_root(restored, limits=limits)
    assert diagnostics.assess_data_root(restored)['model_runs']['historical_diagnostic_count'] == 1


def test_selected_resources_preserve_mixed_declared_and_legacy_history(lattice_env, tmp_path):
    # Reuse the exact compatibility oracle under the installer's resource
    # domain: real capture/restore, strict legacy, relaxed declared tails,
    # later Store work and corruption refusal all run through the same limits.
    with preparation_scope(PreparationLimits(spool_bytes=32*1024*1024, seconds=30)):
        exercise_terminal_legacy(lattice_env, tmp_path, mixed=True)


@pytest.mark.parametrize('fault', ['deadline', 'spool'])
def test_historical_work_observes_active_resource_domain(restored, monkeypatch, fault):
    real_validate = verifier.HistoricalReceipts.validate
    reached = []

    def validate(history):
        job = current_resources()
        reached.append(history.root)
        if fault == 'deadline':
            job.deadline = 0
        else:
            job.max_spool_bytes = 1
            job.last_sample = 0
        return real_validate(history)

    monkeypatch.setattr(verifier.HistoricalReceipts, 'validate', validate)
    with pytest.raises(PreparationDeferred, match='deadline' if fault == 'deadline' else 'spool|disk|budget'):
        with preparation_scope(PreparationLimits(spool_bytes=32*1024*1024, seconds=30)):
            job = current_resources()
            try:
                diagnostics.assess_data_root(restored)
            finally:
                assert job.opened == job.closed and not job.paths
    assert reached == [restored]


def test_legacy_progress_rows_keep_selected_byte_limit(tmp_path):
    root = tmp_path/'model-runs'/'legacy'
    root.mkdir(parents=True)
    (root/'start.json').write_text(json.dumps({'event': 'start', 'invocation_id': 'legacy'}))
    (root/'stdout.log').write_bytes(b'')
    (root/'stderr.log').write_bytes(b'')
    (root/'progress.jsonl').write_text(json.dumps({'channel': 'stdout', 'detail': 'x'*4096})+'\n')
    limits = InventoryLimits(document_bytes=8192)
    assert diagnostics._assess_model_runs(root.parent, limits=limits)['run_count'] == 1
    with pytest.raises(OSError, match='progress row exceeds byte limit'):
        diagnostics._assess_model_runs(root.parent, limits=replace(limits, document_bytes=1024))
