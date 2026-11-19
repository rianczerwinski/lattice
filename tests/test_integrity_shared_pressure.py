"""Shared free-space movement cannot spend an owner's allocation allowance."""
from contextlib import contextmanager
from types import SimpleNamespace
import time

import pytest

from lattice.allocation_runtime import accounting22
from lattice.allocation_runtime.accounting22 import Inventory, BootstrapAccounting, supervisor_policy
from lattice.allocation_runtime.shared23 import SharedCatalog, SharedMonitor
from lattice.allocation_runtime.writer22 import atomic_json
from lattice.repository_operation import operation
from lattice.snapshot_index import JobResources

MIB = 1024**2
GIB = 1024**3
TRIAL = dict(floor_bytes=10*GIB, planned_bytes=4*MIB, admission_free_bytes=18*GIB)


@contextmanager
def owned(root, monkeypatch, side, free):
    root.mkdir()
    monkeypatch.setattr(accounting22.shutil, 'disk_usage', lambda path: SimpleNamespace(free=free))
    with operation(root) as lease:
        inventory = Inventory(root, root/'immutable-index.jsonl')
        retained, _ = inventory.sample()
        catalog = SharedCatalog(root/'catalog', root=root, index=inventory.index,
            execution='shared-pressure', lease=lease, baseline=inventory, growth_budget=4*MIB)
        try:
            if side == 'parent':
                args = SimpleNamespace(free_floor=10*GIB, admit_free=10*GIB,
                    bytes=retained+4*MIB, accounting=root/'absent', accounting_identity='shared-pressure')
                policy = supervisor_policy(catalog, TRIAL)
                check = lambda: policy(args, {}, growth=GIB,
                    volumes=[dict(free_bytes=free)], first=True, final=False)
            else:
                job = JobResources(directory=root, max_spool_bytes=retained+4*MIB,
                    deadline=time.monotonic()+10)
                monitor = SharedMonitor(job, [root], root/'accounting.json', 'shared-pressure',
                    atomic_json, inventory=catalog, trial=TRIAL)
                catalog.admit_cohort([monitor.path])
                # Anonymous descriptors are outside the named-allocation claim.
                monitor.probe = SimpleNamespace(sample=lambda: None, anonymous_error=None,
                    anonymous_bytes=0, anonymous_allocated_bytes=0, metrics=lambda: {})
                check = monitor.sample
            yield catalog, check
        finally:
            catalog.close()


@pytest.mark.parametrize('side', ['parent', 'child'])
def test_unrelated_volume_movement_allows_owned_work(tmp_path, monkeypatch, side):
    # One GiB of planted shared movement exceeds four MiB of owned allowance,
    # with seven GiB still above the real floor. No attribution is inferred.
    with owned(tmp_path/'owned', monkeypatch, side, 17*GIB) as (catalog, check):
        path = catalog.root/'new-owned'
        catalog.admit_cohort([path])
        path.write_bytes(b'x'*32768)
        try:
            check()
        except RuntimeError as error:
            pytest.fail('unrelated volume movement stopped healthy owned work: '+str(error))
        assert 32768 <= catalog.positive_growth_bytes <= 4*MIB


@pytest.mark.parametrize('side', ['parent', 'child'])
def test_own_overgrowth_refuses_even_when_volume_gains_space(tmp_path, monkeypatch, side):
    with owned(tmp_path/'owned', monkeypatch, side, 19*GIB) as (catalog, check):
        path = catalog.root/'new-owned'
        catalog.admit_cohort([path])
        path.write_bytes(b'x'*(5*MIB))
        with pytest.raises(RuntimeError, match='^owned_storage_budget$'):
            check()
        assert catalog.positive_growth_bytes >= 5*MIB


@pytest.mark.parametrize('side', ['parent', 'child'])
def test_real_capacity_floor_still_refuses(tmp_path, monkeypatch, side):
    with owned(tmp_path/'owned', monkeypatch, side, 10*GIB-1) as (_, check):
        with pytest.raises(RuntimeError, match='^(admission_free_floor|free_floor)$'):
            check()


def test_shared_movement_is_explicitly_unattributed_telemetry():
    item = accounting22.check_trial_pressure(TRIAL, 17*GIB)
    assert item['free_bytes'] == 17*GIB and item['net_pressure_bytes'] == GIB
    assert item['incremental_physical_bytes'] is None
    assert item['basis'] == 'shared volume; not exclusive attribution'


def test_bootstrap_uses_capacity_floor_without_shared_growth_charge(tmp_path, monkeypatch):
    monkeypatch.setattr(accounting22.shutil, 'disk_usage', lambda path: SimpleNamespace(free=17*GIB))
    records = []
    job = SimpleNamespace(deadline=time.monotonic()+10, cancel=None, sample=lambda: 1,
        anonymous_error=None, max_spool_bytes=4*MIB, anonymous_bytes=0,
        anonymous_allocated_bytes=0, metrics=lambda: {})
    bootstrap = BootstrapAccounting(job, tmp_path, tmp_path/'bootstrap.json', 'pressure',
        lambda path, item: records.append(item), trial=TRIAL)
    bootstrap.advance('source-check', 1)
    assert records[0]['trial_volume']['net_pressure_bytes'] == GIB
    monkeypatch.setattr(accounting22.shutil, 'disk_usage', lambda path: SimpleNamespace(free=10*GIB-1))
    bootstrap.last = None
    with pytest.raises(RuntimeError, match='^free_floor$'):
        bootstrap.advance('source-check', 1)
