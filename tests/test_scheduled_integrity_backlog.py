"""Native backlog remains healthy across bounded scheduling opportunities."""
from contextlib import closing
from types import SimpleNamespace

import pytest

from lattice import backup_integrity as integrity, backup_operator as operator, backup_pressure
from lattice.repository_checkpoint import Checkpoints
from lattice.repository_verification import health, scrub_state
from lattice.snapshot_repository import Repository, identity
from lattice.snapshot_index import SnapshotResourceRefusal
from test_scheduled_integrity import native, note, reservation, settings


def test_native_healthy_backlog_advances_without_replaying_completed_units(tmp_path, monkeypatch):
    # This exercises continuation under healthy resource inputs. Shared-volume
    # movement from other jobs must not select a different test scenario.
    # Native I/O remains real; the pressure refusals are exercised separately.
    usage = backup_pressure.shutil.disk_usage(tmp_path)
    monkeypatch.setattr(backup_pressure, 'shutil', SimpleNamespace(disk_usage=lambda _: usage))
    repo = native(tmp_path)
    source = tmp_path/'source'
    source.mkdir()
    payload = tmp_path/'payload'
    payload.write_bytes(b'12345678')
    files = {'payload': (payload, *identity(payload))}
    targets = {repo.admit(name, files)['snapshot'] for name in ('first', 'second')}
    path, config = settings(tmp_path, source, repo, max_bytes=8)
    reads = []
    original = Repository.read_batch
    def observe(self, snapshot, *, manifest=None):
        if snapshot in targets:
            reads.append(snapshot)
        return original(self, snapshot, manifest=manifest)
    monkeypatch.setattr(Repository, 'read_batch', observe)
    with reservation(tmp_path) as fd:
        assert operator.main(['integrity', '--config', str(path), '--lease-fd', str(fd)]) == 0
        first = integrity.status(config)
        assert first['state'] == 'complete'  # Opportunity, not full coverage.
        assert first['coverage']['remaining_initial_coverage_bytes'] == 8
        assert first['coverage']['completed_batches_this_step'] == 1
        with closing(Checkpoints(repo)) as store:
            assert health(store)['state'] == 'healthy'
            state = scrub_state(store)
            assert not state['pending'] and len(state['resolved']) == 1
            completed = dict(state['resolved'])
        note(tmp_path, 'healthy-partial-cycle', coverage=first['coverage'])
        assert operator.main(['integrity', '--config', str(path), '--lease-fd', str(fd)]) == 0
        second = integrity.status(config)
        assert second['coverage']['remaining_initial_coverage_bytes'] == 0
        assert len(reads) == 2 and set(reads) == targets
        with closing(Checkpoints(repo)) as store:
            state = scrub_state(store)
            assert all(state['resolved'][key] == value for key, value in completed.items())
        # An opportunity too small for one native unit is visible deferral;
        # it cannot create pending intent or falsely report fresh coverage.
        short = {**config, 'integrity': {**config['integrity'], 'max_bytes': 1}}
        deferred = integrity.run(short, lease_fds=(fd,))
        assert deferred['state'] == 'deferred'
        assert deferred['coverage']['completed_batches_this_step'] == 0
        assert len(reads) == 2
        with closing(Checkpoints(repo)) as store:
            assert health(store)['state'] == 'healthy'
            assert not scrub_state(store)['pending']
        note(tmp_path, 'bounded-cycle-progress-and-zero-work-deferral', reads=reads, coverage=deferred['coverage'])


@pytest.mark.parametrize('fault', ['growth', 'floor'])
def test_native_phase_pressure_still_refuses_declared_limits(tmp_path, monkeypatch, fault):
    mib = 1024 * 1024
    free = [512 * mib]
    monkeypatch.setattr(backup_pressure, 'shutil', SimpleNamespace(
        disk_usage=lambda _: SimpleNamespace(free=free[0])))
    growth_limit = (128 if fault == 'growth' else 1024) * mib
    pressure = backup_pressure.PhasePressure(tmp_path, growth_bytes=growth_limit, min_free_bytes=128 * mib)
    free[0] = (512 - 129) * mib if fault == 'growth' else 127 * mib
    cause = r'shared-volume (?:growth|pressure) budget' if fault == 'growth' else 'operating reserve'
    with pytest.raises(SnapshotResourceRefusal, match=cause):
        pressure.check(force=True)
