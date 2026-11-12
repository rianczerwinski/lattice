"""Portable ownership and observer regressions; no native process execution.

These checks use the installed test environment's canonical lattice package.
Allocation means max(logical bytes, reported blocks), never APFS-exclusive use.
"""
import copy
import json
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from lattice import backup_allocation as allocation
from lattice import backup_pressure as pressure_module
from lattice.backup_attribution import CONTRACT, DOMAINS, owned_growth, positive_growth
from lattice.backup_pressure import PhasePressure
from lattice.repository_operation import operation
from lattice.snapshot_index import JobResources, SnapshotResourceRefusal


@pytest.fixture(autouse=True)
def forbid_native_processes(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("portable allocation regression attempted native dispatch")

    # Scoped patches are restored by pytest; importing this file changes no
    # process globals, import search paths, audit hooks or package identities.
    monkeypatch.setattr(allocation.subprocess, "Popen", forbidden)
    monkeypatch.setattr(allocation.subprocess, "run", forbidden)
    monkeypatch.setattr(allocation, "native_unlinked", forbidden)


def observation(growth=0):
    return {
        "contract_version": CONTRACT,
        "execution": "allocation-regression",
        "baseline": "retained-before-writes",
        "state": "complete",
        "started_monotonic": 99.0,
        "finished_monotonic": 99.5,
        "native_open_unlinked": "observed-none",
        "domains": {
            name: {"coverage": "complete", "retained_baseline_bytes": 1000,
                   "positive_growth_bytes": growth if name == "payload" else 0}
            for name in DOMAINS
        },
    }


def make_pressure(path, callback):
    return PhasePressure(
        path, growth_bytes=100, min_free_bytes=1000, owned_observer=callback,
        execution="allocation-regression", allocation_baseline="retained-before-writes",
    )


def test_unrelated_volume_growth_is_not_owned_growth(tmp_path, monkeypatch):
    readings = iter((10000, 2000))
    monkeypatch.setattr(pressure_module.shutil, "disk_usage", lambda path: SimpleNamespace(free=next(readings)))
    monkeypatch.setattr(pressure_module, "time", SimpleNamespace(monotonic=lambda: 100.0))
    pressure = make_pressure(tmp_path, lambda: observation(10))
    assert pressure.observation["owned_growth_bytes"] == 10
    assert pressure.observation["net_growth_bytes"] == 8000


def test_owned_growth_refuses_even_when_global_free_increases(tmp_path, monkeypatch):
    readings = iter((10000, 20000))
    monkeypatch.setattr(pressure_module.shutil, "disk_usage", lambda path: SimpleNamespace(free=next(readings)))
    monkeypatch.setattr(pressure_module, "time", SimpleNamespace(monotonic=lambda: 100.0))
    with pytest.raises(SnapshotResourceRefusal, match="owned growth"):
        make_pressure(tmp_path, lambda: observation(101))


def test_retained_bytes_and_deleted_inodes_supply_no_growth_credit():
    # Independent planted values: a retired 10,000-byte inode cannot cancel
    # the 500-byte new inode or the other inode's 50-byte increase.
    assert positive_growth([(10000, 0), (0, 500), (100, 150)]) == 550
    assert positive_growth([(10000, 10000)]) == 0
    assert owned_growth(observation(), execution="allocation-regression",
                        baseline="retained-before-writes", now=100.0,
                        freshness_seconds=6.0) == 0


@pytest.mark.parametrize("defect", [
    "missing", "failed", "unavailable", "missing-domain", "incomplete-domain",
    "native-unknown", "execution", "baseline", "stale", "future", "negative",
])
def test_bad_observation_invalidates_last_good_and_cannot_be_reused(tmp_path, monkeypatch, defect):
    monkeypatch.setattr(pressure_module.shutil, "disk_usage", lambda path: SimpleNamespace(free=20000))
    monkeypatch.setattr(pressure_module, "time", SimpleNamespace(monotonic=lambda: 100.0))
    row = observation(10)
    pressure = make_pressure(tmp_path, lambda: row)
    assert pressure.observation["owned_growth_bytes"] == 10
    if defect == "missing":
        row = None
    elif defect in ("failed", "unavailable"):
        row["state"] = defect
    elif defect == "missing-domain":
        row["domains"].pop("native-repository")
    elif defect == "incomplete-domain":
        row["domains"]["metadata"]["coverage"] = "incomplete"
    elif defect == "native-unknown":
        row["native_open_unlinked"] = "unknown"
    elif defect in ("execution", "baseline"):
        row[defect] = "different-binding"
    elif defect == "stale":
        row["started_monotonic"] = 94.0  # Freshness boundary is exclusive.
    elif defect == "future":
        row["finished_monotonic"] = 101.0
    else:
        row["domains"]["metadata"]["positive_growth_bytes"] = -1
    with pytest.raises(SnapshotResourceRefusal):
        pressure.check(force=True)
    assert pressure.last_sample is None
    assert pressure.observation["state"] == "unavailable"
    assert "accounting_error" in pressure.observation
    assert "owned_growth_bytes" not in pressure.observation
    # The failed sample must not throttle the next check into accepting the
    # previous good observation during the ordinary half-second interval.
    with pytest.raises(SnapshotResourceRefusal):
        pressure.check()


@pytest.fixture
def ledger_factory(tmp_path):
    home = tmp_path.resolve()
    repository, control = home / "repository", home / "control"
    repository.mkdir()
    control.mkdir()
    retained = repository / "retained"
    retained.write_bytes(b"r" * 131072)
    ledgers = []
    with operation(repository) as lease:
        def open_ledger(**overrides):
            options = dict(roots={repository: "native-repository", control: "control"},
                           execution="allocation-regression", lease=lease,
                           repository=repository, max_entries=2)
            options.update(overrides)
            ledger = allocation.AllocationLedger(home / "ledger", **options)
            ledgers.append(ledger)
            return ledger

        def close_ledger(ledger):
            # Transfer cleanup ownership before closing, including close errors.
            ledgers.remove(ledger)
            ledger.close()

        try:
            yield SimpleNamespace(home=home, repository=repository, control=control,
                                  retained=retained, lease=lease, open=open_ledger,
                                  close=close_ledger)
        finally:
            for ledger in tuple(ledgers):
                close_ledger(ledger)


def seal(ledger):
    # Bound a failed implementation without an unbounded polling loop.
    for _ in range(100):
        if ledger.inventory_step(seconds=0.1):
            return
    pytest.fail("small allocation fixture did not finish its inventory")


def repository_growth(ledger):
    return ledger.sample()["domains"]["native-repository"]["positive_growth_bytes"]


def test_unrelated_file_growth_is_not_charged_to_owned_roots(ledger_factory):
    fixture = ledger_factory
    ledger = fixture.open()
    seal(ledger)
    before = copy.deepcopy(ledger.sample()["domains"])
    (fixture.home / "foreign").write_bytes(b"f" * 262144)
    after = ledger.sample()["domains"]
    # The ledger itself may grow in control; all other domains stay unchanged.
    for domain in DOMAINS - {"control"}:
        assert after[domain] == before[domain]


def test_unchanged_retained_payload_is_not_statted_on_repeated_ticks(ledger_factory, monkeypatch):
    fixture = ledger_factory
    ledger = fixture.open()
    seal(ledger)
    original_lstat, original_stat = Path.lstat, Path.stat

    def forbid_retained(original):
        def checked(path, *args, **kwargs):
            assert path != fixture.retained, "unchanged retained payload was statted"
            return original(path, *args, **kwargs)
        return checked

    monkeypatch.setattr(Path, "lstat", forbid_retained(original_lstat))
    monkeypatch.setattr(Path, "stat", forbid_retained(original_stat))
    for _ in range(3):
        ledger.tick(force=True)
        assert ledger.last["state"] == "complete"


def test_new_owned_inode_is_charged(ledger_factory):
    fixture = ledger_factory
    ledger = fixture.open()
    seal(ledger)
    before = repository_growth(ledger)
    (fixture.repository / "new").write_bytes(b"n" * 65536)
    assert repository_growth(ledger) >= before + 65536


@pytest.mark.parametrize("baseline", [False, True])
def test_queued_directory_retirement_preserves_charge(ledger_factory, baseline):
    fixture = ledger_factory
    ledger = fixture.open()
    seal(ledger)
    directory = fixture.control / "readback"
    directory.mkdir()
    replacement = fixture.control / "replacement"
    replacement.mkdir()
    payload = directory / "payload"
    payload.write_bytes(b"r" * 65536)
    before = ledger.sample()["domains"]["control"]["positive_growth_bytes"]
    # An interrupted page leaves queued membership; retirement can finish
    # before the next observer opens that directory. Retain its inode fence.
    ledger.db.execute("UPDATE dirs SET scanned=0 WHERE path=?", (str(directory),))
    row = ledger.db.execute(
        "SELECT path,domain,dev,ino,mtime,ctime,offset,skipped FROM dirs WHERE path=?",
        (str(directory),),
    ).fetchone()
    payload.unlink()
    directory.rmdir()
    if baseline:
        with pytest.raises(FileNotFoundError):
            ledger._page(row, baseline=True, deadline=time.monotonic() + 1)
    else:
        assert ledger._page(row, baseline=False, deadline=time.monotonic() + 1)
    # This is positive-growth accounting: retirement never spends prior charge.
    after = ledger.sample()["domains"]["control"]["positive_growth_bytes"]
    assert after >= before >= 65536
    replacement.rename(directory)
    with pytest.raises(OSError, match="allocation directory replaced"):
        ledger.sample()
    directory.rmdir()


def test_active_inode_growth_cannot_spend_retained_shrinkage(ledger_factory):
    fixture = ledger_factory
    active = fixture.repository / "active"
    active.write_bytes(b"a" * 8192)
    ledger = fixture.open()
    seal(ledger)
    ledger.watch(active)
    before = repository_growth(ledger)
    # Truncate only this planted fixture; no retained source/evidence is removed.
    with fixture.retained.open("r+b") as stream:
        stream.truncate(0)
    with active.open("ab") as stream:
        stream.write(b"a" * 65536)
    after = repository_growth(ledger)
    assert after >= before + 65536
    with active.open("r+b") as stream:
        stream.truncate(8192)
    assert repository_growth(ledger) >= after  # No high-water deletion credit.


@pytest.mark.parametrize("defect", ["missing-observer", "incomplete", "wrong-group", "error"])
def test_native_observation_failure_clears_and_publishes_unavailable(ledger_factory, defect):
    fixture = ledger_factory
    ledger = fixture.open()
    seal(ledger)
    ledger.tick(force=True)
    assert json.loads(ledger.observation_path.read_bytes())["state"] == "complete"
    # Register through the writer boundary before injecting observation faults.
    ledger.native_observer = lambda pgid, home: {'state':'observed-open-unlinked','pgid':pgid,'coverage':'complete','reference_coverage':'lsof-unlinked-cross-check','processes':[],'files':[],'started_monotonic':time.monotonic(),'finished_monotonic':time.monotonic()}
    ledger.native_started(123, fixture.control, pgid=456)
    if defect == "missing-observer":
        ledger.native_observer = None
    elif defect == "incomplete":
        ledger.native_observer = lambda pgid, home: {"state": "unknown", "pgid": pgid}
    elif defect == "wrong-group":
        ledger.native_observer = lambda pgid, home: {'state':'observed-open-unlinked','pgid':999,'coverage':'complete','reference_coverage':'lsof-unlinked-cross-check','processes':[],'files':[],'started_monotonic':time.monotonic(),'finished_monotonic':time.monotonic()}
    elif defect == "error":
        def failed_observer(pgid, home):
            raise OSError("descriptor observation failed")
        ledger.native_observer = failed_observer
    with pytest.raises(OSError):
        ledger.tick(force=True)
    assert ledger.last is None
    published = json.loads(ledger.observation_path.read_bytes())
    assert published["state"] == "unavailable"
    assert published["execution"] == ledger.execution
    assert published["baseline"] == ledger.baseline
    assert "error" in published


def test_explicit_native_observation_binds_actual_group(ledger_factory):
    fixture = ledger_factory
    ledger = fixture.open()
    seal(ledger)
    ledger.native_observer = lambda pgid, home: {'state':'observed-open-unlinked','pgid':pgid,'coverage':'complete','reference_coverage':'lsof-unlinked-cross-check','processes':[],'files':[],'started_monotonic':time.monotonic(),'finished_monotonic':time.monotonic()}
    ledger.native_started(123, fixture.control, pgid=456)
    calls = []

    def descriptors(pgid, home):
        calls.append((pgid, home))
        return {'state':'observed-open-unlinked','pgid':pgid,'coverage':'complete','reference_coverage':'lsof-unlinked-cross-check','processes':[],'files':[],'started_monotonic':time.monotonic(),'finished_monotonic':time.monotonic()}

    row = ledger.sample(native_observer=descriptors)
    assert calls == [(456, fixture.control)]
    assert row["native_open_unlinked"] == "observed-none"
    assert len(row["native_descriptors"]) == 1
    assert row["native_descriptors"][0]["pgid"] == 456
    assert row["native_descriptors"][0]["files"] == []


def test_stale_registered_resource_observation_cannot_reuse_last_good(ledger_factory, monkeypatch):
    ledger = ledger_factory.open()
    seal(ledger)
    ledger.tick(force=True)
    resources = JobResources(max_spool_bytes=2**20)
    # The real resource object is wired; simulate its sampler failing to renew
    # freshness, independently of the outer author's anonymous-spill checks.
    monkeypatch.setattr(resources, "sample", lambda: None)
    ledger.resources = resources
    with pytest.raises(OSError, match="stale"):
        ledger.tick(force=True)
    assert ledger.last is None
    assert json.loads(ledger.observation_path.read_bytes())["state"] == "unavailable"


def test_partial_inventory_cursor_resumes_before_baseline_can_seal(ledger_factory):
    fixture = ledger_factory
    # One directory and 17 members exceed a single two-entry page.
    for number in range(17):
        (fixture.repository / str(number)).write_bytes(b"x")
    ledger = fixture.open()
    assert not ledger.inventory_step(seconds=0)
    with pytest.raises(OSError, match="baseline incomplete"):
        ledger.sample()
    row = ledger.db.execute(
        "SELECT path,domain,dev,ino,mtime,ctime,offset,skipped FROM dirs WHERE path=?",
        (str(fixture.repository),),
    ).fetchone()
    assert not ledger._page(row, baseline=True, deadline=allocation.time.monotonic() + 1)
    ledger.db.commit()
    cursor_sql = "SELECT offset,skipped,scanned FROM dirs WHERE path=?"
    cursor = ledger.db.execute(cursor_sql, (str(fixture.repository),)).fetchone()
    assert cursor[0] > 0 or cursor[1] > 0
    assert cursor[2] == 0
    partial_count = ledger.db.execute("SELECT count(*) FROM files").fetchone()[0]
    assert partial_count == 4  # Two root directories plus one two-member page.
    fixture.close(ledger)
    resumed = fixture.open()
    assert resumed.baseline is None
    assert resumed.db.execute(cursor_sql, (str(fixture.repository),)).fetchone() == cursor
    assert resumed.db.execute("SELECT count(*) FROM files").fetchone()[0] == partial_count
    seal(resumed)
    expected = {str(fixture.repository), str(fixture.control), str(fixture.retained)}
    expected.update(str(fixture.repository / str(number)) for number in range(17))
    assert {row[0] for row in resumed.db.execute("SELECT path FROM files")} == expected
    assert resumed.sample()["baseline"] == resumed.baseline


def test_retry_preserves_baseline_and_positive_inode_high_water(ledger_factory):
    fixture = ledger_factory
    ledger = fixture.open()
    seal(ledger)
    baseline = ledger.baseline
    (fixture.repository / "new").write_bytes(b"n" * 65536)
    before = repository_growth(ledger)
    assert before >= 65536
    fixture.close(ledger)
    resumed = fixture.open()
    assert resumed.baseline == baseline
    assert repository_growth(resumed) == before


@pytest.mark.parametrize("binding", ["execution", "roots"])
def test_persistent_baseline_rejects_changed_bindings(ledger_factory, binding):
    fixture = ledger_factory
    ledger = fixture.open()
    seal(ledger)
    fixture.close(ledger)
    overrides = {"execution": "different-execution"}
    if binding == "roots":
        overrides = {"roots": {fixture.repository: "native-repository", fixture.control: "metadata"}}
    with pytest.raises(OSError, match="identity drift"):
        fixture.open(**overrides)
