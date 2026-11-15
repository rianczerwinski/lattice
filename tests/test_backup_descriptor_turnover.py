"""Synthetic syscall schedules through production observation and accounting.

Pytest supplies a temporary evidence directory by default; TURNOVER_EVIDENCE
can select a retained directory. No libproc, lsof, signals, workload, or
installed service is used.
"""
import ctypes
import json
import os
from pathlib import Path
import stat
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import pytest

from lattice import backup_allocation as allocation, backup_observation as observation
from lattice.repository_operation import operation


class RawKernel:
    """Reuse E85's raw vnode ABI schedule; the production vnode reader is real."""
    device = 1
    def __init__(self, mode):
        self.mode = mode
        self.calls = 0
        self.censuses = 0
        self.now = time.monotonic()
        self.lib = SimpleNamespace(proc_pidfdinfo=self.syscall)

    def group(self, pgid):
        return set() if self.mode in ('escape', 'exit') and self.calls else {123}

    def exited(self, pid):
        return self.mode == 'exit'

    def process(self, pid, pgid):
        if self.mode == 'identity-esrch':
            raise observation.DescriptorReadUnavailable(3, 'planted zero identity ESRCH')
        born = 91 if self.mode == 'incarnation' and self.calls else 90
        return [pid, pgid, born, 0]

    def descriptors(self, pid):
        return {5: 2} if self.mode == 'kind' and self.calls else {5: 1}

    def vnode(self, pid, fd):
        return observation.DarwinDescriptors.vnode(self, pid, fd)

    def syscall(self, pid, fd, flavor, pointer, size):
        self.calls += 1
        if self.mode == 'clock':
            self.now += 0.7
        if (self.mode in ('ebadf', 'kind', 'persistent', 'clock', 'wrapper-clock', 'escape', 'exit', 'incarnation', 'esrch', 'denied', 'short') and (self.calls == 1 or self.mode in ('persistent', 'clock'))) or (self.mode == 'vnode-denied' and self.calls >= 3):
            ctypes.set_errno(1 if self.mode in ('denied', 'vnode-denied') else 3 if self.mode in ('esrch', 'exit') else 9)
            return 1 if self.mode == 'short' else 0
        row = dict(dev=self.device, ino=700, mode=stat.S_IFREG | 0o600, nlink=0,
                   birthtime=100, birthtimensec=123, generation=0,
                   size=16384, blocks=32, mtime=101, mtimensec=0)
        if self.mode in ('vnode', 'vnode-denied') and self.calls >= 2:
            row.update(ino=701, size=32768, blocks=64)
        if self.mode == 'birth-conflict' and self.calls >= 2:
            row['generation'] += 1
        if self.mode == 'mode-conflict' and self.calls >= 2:
            row['mode'] ^= 0o100
        if self.mode == 'malformed':
            row['blocks'] = -1
        value = pointer._obj.vnode.stat
        for name, amount in row.items():
            setattr(value, name, amount)
        ctypes.set_errno(0)
        return size

    def census(self, argv, *, stdout, **kwargs):
        self.censuses += 1
        if self.mode == 'wrapper-clock':
            self.now += 0.8
        if self.mode in ('kind', 'escape', 'exit') and self.calls:
            raw = ''
        elif self.mode in ('empty', 'identity-esrch'):
            raw = ''
        else:
            ino = 701 if self.mode == 'vnode' and self.calls >= 2 else 700
            fd = 'mem' if self.mode == 'mapping' else '5'
            raw = f'p123\nf{fd}\ntREG\nD{self.device & 0xffffffff:x}\ni{ino}\nk0\n'
        stdout.write(raw.encode())
        stdout.flush()
        return SimpleNamespace(returncode=0 if raw else 1)


class TurnoverChecks(unittest.TestCase):
    @pytest.fixture(autouse=True)
    def evidence_directory(self, tmp_path):
        self.default_evidence = tmp_path

    def setUp(self):
        evidence = os.environ.get('TURNOVER_EVIDENCE')
        root = Path(evidence) if evidence else self.default_evidence
        self.home = root / self._testMethodName
        self.home.mkdir(parents=True, exist_ok=False)
        self.repository = self.home / 'repository'
        self.control = self.home / 'control'
        self.repository.mkdir()
        self.control.mkdir()
        self.owner = operation(self.repository)
        self.lease = self.owner.__enter__()
        self.addCleanup(self.owner.__exit__, None, None, None)
        self.new_ledger()
        self.addCleanup(lambda: self.ledger.close())
        self.state = observation.DescriptorObserverState()

    def new_ledger(self):
        self.ledger = allocation.AllocationLedger(
            self.home / 'ledger', roots={self.repository: 'native-repository', self.control: 'control'},
            execution='turnover', lease=self.lease, repository=self.repository, persistent_journal=True)
        for _ in range(20):
            if self.ledger.inventory_step():
                break
        else:
            self.fail('tiny synthetic baseline did not seal')
        self.ledger.put('native:123', json.dumps(dict(home=str(self.control), pgid=456)))
        self.ledger.db.commit()

    def reopen(self):
        self.ledger.close()
        self.new_ledger()

    def sample(self, mode, *, clock=False):
        self.query = RawKernel(mode)
        with patch.object(observation, 'DarwinDescriptors', lambda: self.query), patch.object(allocation.subprocess, 'run', self.query.census), patch.object(allocation, '_descriptor_state', self.state):
            # Save the real raw method before replacing the constructor.
            self.query.vnode = lambda pid, fd: RAW_VNODE(self.query, pid, fd)
            if clock:
                with patch.object(allocation.time, 'monotonic', lambda: self.query.now):
                    return self.ledger.sample(native_observer=allocation.native_unlinked)
            return self.ledger.sample(native_observer=allocation.native_unlinked)

    def charge(self):
        return self.ledger.db.execute("SELECT coalesce(sum(amount),0) FROM growth WHERE ino IN (700,701)").fetchone()[0]

    def failed(self):
        self.assertIsNone(self.ledger.last)
        self.assertIsNotNone(self.ledger.get('native:123'))
        self.assertFalse(self.state.history)

    def test_zero_ebadf_present_number_completes_only_later_round(self):
        row = self.sample('ebadf')
        self.assertEqual(self.charge(), 16384)
        evidence = row['native_descriptors'][0]
        self.assertEqual(evidence['coverage'], 'complete')
        self.assertEqual(len(evidence['topology_invalidations']), 1)
        self.assertTrue(evidence['topology_invalidations'][0]['topology']['fd_still_present'])
        self.assertEqual(self.query.calls, 3)
        self.assertEqual(self.query.censuses, 3)

    def test_vnode_replacement_retains_both_charges_after_reopen(self):
        row = self.sample('vnode')
        evidence = row['native_descriptors'][0]
        self.assertEqual([v['ino'] for v in evidence['files']], [701])
        self.assertEqual(evidence['holders'], [[123, 5, 1, 701]])
        self.assertEqual(evidence['topology_invalidations'][0]['reason'], 'native descriptor slot replaced')
        self.assertEqual(self.charge(), 49152)
        self.reopen()
        self.sample('kind')
        self.assertEqual(self.charge(), 49152)

    def test_kind_replacement_requires_fresh_complete_empty_coverage(self):
        row = self.sample('kind')
        evidence = row['native_descriptors'][0]
        self.assertEqual(evidence['files'], [])
        self.assertEqual(evidence['unmeasured_transients'], [[1, 700]])
        self.assertEqual(evidence['topology_invalidations'][0]['topology']['confirmed_kind'], 2)
        self.assertEqual(self.query.censuses, 3)
        self.assertEqual(self.charge(), 0)

    def test_persistent_unknown_refuses_after_original_eight_rounds(self):
        with self.assertRaisesRegex(TimeoutError, 'eight complete rounds'):
            self.sample('persistent')
        self.assertEqual(self.query.calls, 8)
        self.failed()

    def test_original_two_second_clock_is_not_renewed(self):
        with self.assertRaises(TimeoutError):
            self.sample('clock', clock=True)
        self.assertLess(self.query.calls, 8)
        self.failed()

    def test_wrapper_clock_includes_all_replacement_censuses(self):
        with self.assertRaises(TimeoutError):
            self.sample('wrapper-clock', clock=True)
        self.failed()

    def test_pending_member_cannot_escape_into_later_empty_census(self):
        # A read races before the next round; remove membership after the first
        # confirmation, so only carryover can distinguish escape from empty.
        counts = {'group': 0}
        def group(query, pgid):
            counts['group'] += 1
            if counts['group'] <= 2:
                return {123}
            return set()
        with patch.object(RawKernel, 'group', group):
            with self.assertRaisesRegex(OSError, 'departure without confirmed exit'):
                self.sample('escape')
        self.failed()

    def test_pending_unidentified_member_cannot_vanish_as_empty_success(self):
        counts = {'group': 0}
        def group(query, pgid):
            counts['group'] += 1
            return {123} if counts['group'] <= 2 else set()
        with patch.object(RawKernel, 'group', group):
            with self.assertRaisesRegex(OSError, 'departure without confirmed exit'):
                self.sample('identity-esrch')
        self.failed()

    def test_zero_esrch_then_confirmed_exit_remains_bounded_data(self):
        row = self.sample('exit')
        self.assertEqual(row['native_descriptors'][0]['files'], [])
        self.assertEqual(self.charge(), 0)

    def test_denial_short_malformed_and_identity_conflicts_refuse(self):
        for mode in ('denied', 'short', 'malformed', 'incarnation', 'birth-conflict', 'mode-conflict', 'mapping'):
            with self.subTest(mode=mode):
                with self.assertRaises(OSError):
                    self.sample(mode)
                self.failed()

    def test_valid_charge_survives_later_denial_without_success(self):
        self.sample('vnode')
        self.state = observation.DescriptorObserverState()
        with self.assertRaises(OSError):
            self.sample('denied')
        self.failed()
        self.reopen()
        self.assertEqual(self.charge(), 49152)

    def test_partial_charge_commits_before_later_round_denial(self):
        with self.assertRaises(OSError):
            self.sample('vnode-denied')
        self.failed()
        self.assertEqual(self.charge(), 49152)
        self.reopen()
        self.assertEqual(self.charge(), 49152)

    def test_named_baseline_is_subtracted_and_duplicate_not_recharged(self):
        # Independently planted existing inode baseline; this is production's
        # positive-growth contract, not the private total-owned arithmetic.
        device = self.repository.stat().st_dev
        info = SimpleNamespace(st_dev=device, st_ino=700, st_birthtime=100 + 123e-9,
                               st_mode=stat.S_IFREG | 0o600,
                               st_size=4096, st_blocks=8)
        if hasattr(os.stat_result, 'st_birthtime_ns'):
            info.st_birthtime_ns = 100000000123
        self.ledger._record(self.repository / 'planted', 'native-repository', baseline=True, info=info)
        self.ledger.db.commit()
        with patch.object(RawKernel, 'device', device):
            self.sample('ebadf')
            self.assertEqual(self.charge(), 12288)
            self.sample('ebadf')
            self.assertEqual(self.charge(), 12288)

    def test_enclosing_six_second_clock_still_refuses(self):
        with self.ledger.observation(started=time.monotonic() - 6.01):
            with self.assertRaisesRegex(allocation.SnapshotResourceRefusal, 'stale'):
                self.sample('ebadf')
        self.failed()


RAW_VNODE = observation.DarwinDescriptors.vnode
