"""Mapped-reference policy through the product observer, wrapper and SQLite ledger.

Only libproc replies and lsof transport are substituted. No native probe,
subprocess, service, historical packet or private source loader participates.
Charges use max(logical bytes, reported blocks * 512), not APFS exclusivity.
"""
import ctypes
import json
import stat
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from lattice import backup_allocation as allocation
from lattice import backup_observation as observation
from lattice.repository_operation import operation


PID, GROUP = 123, 120
ROW = dict(dev=17, ino=73, mode=stat.S_IFREG | 0o600, nlink=0,
           birthtime=1600000000, birthtimensec=123456789, generation=4,
           size=65536, blocks=160, mtime=1600000000, mtimensec=0)
EXPECTED_CHARGE = 81920
RAW = b"p123\nftxt\ntREG\nD0x11\ni73\nk0\n"
NUMERIC = b"f3\ntREG\nD0x11\ni73\nk0\n"
SUBMAP_ADDRESS, SUBMAP_SIZE = 6442450944, 2080374784


class Kernel(observation.DarwinDescriptors):
    """Supply native replies while retaining the actual bounded mapping walk."""

    def __init__(self, scenario="matched", submaps=1):
        # Avoid CDLL initialization: every native boundary is planted.
        self.scenario, self.submaps = scenario, submaps
        self.mapping_diagnostics = []
        self.mapping_diagnostics_total = 0
        self.mapping_diagnostics_bytes = 2
        self.lib = SimpleNamespace(proc_pidinfo=self.pidinfo)
        self.walks = self.censuses = 0
        self.cursors = []

    def group(self, pgid):
        assert pgid == GROUP
        return {PID}

    def exited(self, pid):
        return False

    def process(self, pid, pgid):
        assert (pid, pgid) == (PID, GROUP)
        return [PID, GROUP, 101, 2]

    def descriptors(self, pid):
        return {3: 1} if self.scenario in ("fd-only", "fd-disappears") else {7: 6}

    def vnode(self, pid, fd):
        assert (pid, fd) == (PID, 3)
        return dict(ROW)

    def mappings(self, pid, budget):
        self.walks += 1
        return super().mappings(pid, budget)

    def pidinfo(self, pid, flavor, cursor, pointer, size):
        assert (pid, flavor, size) == (PID, 8, ctypes.sizeof(observation._RegionPathInfo))
        self.cursors.append(cursor)
        end = SUBMAP_ADDRESS + SUBMAP_SIZE * self.submaps
        if cursor == end:
            ctypes.set_errno(22)
            return 0
        value = pointer._obj
        mapped = self.scenario not in ("fd-only", "fd-disappears", "empty")
        mapped = mapped and not (self.scenario == "turnover" and self.walks > 1)
        if mapped and cursor in (0, 69632):
            value.region.address = 4096 if cursor == 0 else 131072
            value.region.size = 65536
            for key, number in ROW.items():
                setattr(value.vnodepath.vnode.stat, key, number)
        else:
            index = 0 if cursor in (0, 196608) else (cursor - SUBMAP_ADDRESS) // SUBMAP_SIZE
            assert 0 <= index < self.submaps
            value.region.address = SUBMAP_ADDRESS + index * SUBMAP_SIZE
            value.region.size = SUBMAP_SIZE
            value.region.flags = 1
        ctypes.set_errno(0)
        return size

    def census(self, argv, *, stdout, stderr, **kwargs):
        assert argv == ["/usr/sbin/lsof", "-nP", "-a", "-g", str(GROUP),
                        "+L1", "-F", "pftDik"]
        self.censuses += 1
        raw = RAW
        if self.scenario == "unmatched":
            raw += b"fmem\ntREG\nD0x11\ni74\nk0\n"
        elif self.scenario == "fd-only":
            raw += NUMERIC
        elif self.scenario == "fd-disappears":
            raw = RAW + NUMERIC if self.censuses == 1 else b"p123\n" + NUMERIC
        elif self.scenario == "empty" or (self.scenario == "turnover" and self.censuses > 1):
            raw = b""
        stdout.write(raw)
        stdout.flush()
        return SimpleNamespace(returncode=0 if raw else 1)


class Ledger:
    def __init__(self, root, lease):
        self.root, self.lease = root, lease
        self.repository, self.control = root / "repository", root / "control"
        self.home = self.control / "command"
        self.open()

    def open(self):
        self.value = allocation.AllocationLedger(
            self.root / "ledger",
            roots={self.repository: "native-repository", self.control: "control"},
            execution="mapped-reference-regression", lease=self.lease,
            repository=self.repository, persistent_journal=True)
        for _ in range(20):
            if self.value.inventory_step():
                break
        else:
            raise AssertionError("tiny baseline did not seal")
        if self.value.get("native:123") is None:
            self.value.put("native:123", json.dumps(dict(home=str(self.home), pgid=GROUP)))
            self.value.db.commit()
        self.observer = observation.DescriptorObserverState()

    def reopen(self):
        self.value.close()
        self.open()

    def sample(self, kernel):
        with patch.object(observation, "DarwinDescriptors", return_value=kernel), \
             patch.object(allocation.subprocess, "run", kernel.census), \
             patch.object(allocation, "_descriptor_state", self.observer):
            return self.value.sample(native_observer=allocation.native_unlinked)

    def charges(self):
        return self.value.db.execute(
            "SELECT amount FROM growth WHERE dev=? AND ino=?", (ROW["dev"], ROW["ino"])
        ).fetchall()


@pytest.fixture
def ledger(tmp_path):
    (tmp_path / "repository").mkdir()
    (tmp_path / "control" / "command").mkdir(parents=True)
    with operation(tmp_path / "repository") as lease:
        result = Ledger(tmp_path, lease)
        try:
            yield result
        finally:
            result.value.close()


@pytest.mark.parametrize("submaps", [1, 4097], ids=["valid-submap", "diagnostic-saturation"])
def test_double_mapping_charges_one_inode_and_submaps_grant_no_authority(ledger, submaps):
    kernel = Kernel(submaps=submaps)
    result = ledger.sample(kernel)
    evidence = result["native_descriptors"][0]
    assert evidence["coverage"] == "complete"
    assert evidence["reference_coverage"] == "lsof-unlinked-cross-check"
    assert evidence["lsof_before"] == evidence["lsof_after"] == RAW.decode()
    assert evidence["mapped_holders"] == [[PID, "mapping", 17, 73]]
    assert evidence["holders"] == []
    assert len(evidence["files"]) == len(evidence["mapping_measurements"]) == 1
    row = evidence["files"][0]
    for field, expected in ROW.items():
        assert row[field] == expected
    assert row["logical_bytes"] == ROW["size"]
    assert row["allocated_bytes"] == ROW["blocks"] * 512
    assert ledger.charges() == [(EXPECTED_CHARGE,)]
    assert kernel.walks == kernel.censuses == 2
    assert kernel.cursors.count(0) == 2
    assert evidence["mapping_diagnostics_total"] == 2 * submaps
    sample = evidence["mapping_diagnostics"]
    assert len(sample) == min(2 * submaps, 16)
    assert len(json.dumps(sample).encode("ascii")) <= 4096
    assert evidence["mapping_diagnostics_omitted"] == 2 * submaps - len(sample)
    assert all(item["state"] == "unmeasured-submap" for item in sample)
    ledger.reopen()
    empty = ledger.sample(Kernel("empty"))["native_descriptors"][0]
    assert empty["files"] == empty["mapped_holders"] == []
    assert ledger.charges() == [(EXPECTED_CHARGE,)]


@pytest.mark.parametrize("scenario", ["unmatched", "fd-only", "fd-disappears"])
def test_unknown_mapping_or_fd_alias_refuses_with_retained_charge(ledger, scenario):
    kernel = Kernel(scenario)
    expected = "disappeared native mapping" if scenario == "fd-disappears" else "eight complete rounds"
    with pytest.raises(OSError, match=expected):
        ledger.sample(kernel)
    assert ledger.value.last is None
    assert ledger.value.get("native:123") is not None
    assert not ledger.observer.history
    assert ledger.charges() == [(EXPECTED_CHARGE,)]
    ledger.reopen()
    assert ledger.charges() == [(EXPECTED_CHARGE,)]


def test_invalidated_mapping_can_depart_without_losing_attribution_or_charge(ledger):
    kernel = Kernel("turnover")
    evidence = ledger.sample(kernel)["native_descriptors"][0]
    assert evidence["coverage"] == "complete"
    assert evidence["files"] == evidence["mapped_holders"] == []
    assert evidence["lsof_before"] == evidence["lsof_after"] == ""
    assert len(evidence["topology_invalidations"]) == 1
    assert evidence["topology_invalidations"][0]["reason"] == "native mapped region set changed"
    attributed = [row for batch in evidence["measurements"]
                  for row in batch.get("mapping_measurements", [])]
    assert attributed == [dict(process=[PID, GROUP, 101, 2],
                               allocation=[17, 73, 1600000000, 123456789, 4])]
    assert kernel.walks == 2
    assert kernel.censuses == 3
    assert ledger.charges() == [(EXPECTED_CHARGE,)]
    ledger.reopen()
    ledger.sample(Kernel("empty"))
    assert ledger.charges() == [(EXPECTED_CHARGE,)]
