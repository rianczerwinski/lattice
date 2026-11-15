"""Owned sibling exit under production accounting; synthetic syscalls only."""
import ctypes
import threading
import time
import stat
import types
import unittest
from unittest.mock import patch
from lattice import backup_allocation as allocation, backup_observation as observation
from test_backup_descriptor_turnover import TurnoverChecks
RAW_PROCESS=observation.DarwinDescriptors.process
RAW_VNODE=observation.DarwinDescriptors.vnode

class OwnedProcess:
    """Only wait/poll on this object can supply the planted owned exit status."""
    pid = 124

    def __init__(self):
        self.dead = threading.Event()
        self.allow = threading.Event()
        self.reaped = threading.Event()
        self.returncode = None
        self.wait_calls = 0

    def wait(self, timeout=None):
        self.wait_calls += 1
        if not self.dead.wait(1) or not self.allow.wait(1):
            raise TimeoutError('planted owner was not allowed to reap')
        self.returncode = 23
        self.reaped.set()
        return self.returncode

    def poll(self):
        return self.returncode

class Kernel:
    """Plant BSD/vnode syscall replies; execute real raw ABI readers and wrapper."""

    def __init__(self, process, mode='owned', *, obs=observation, raw_process=RAW_PROCESS, raw_vnode=RAW_VNODE):
        self.owned = process
        self.mode = mode
        self.obs = obs
        self.raw_process, self.raw_vnode = (raw_process, raw_vnode)
        self.pending = False
        self.confirmed = False
        self.identity_failures = 0
        self.censuses = 0
        self.now = time.monotonic()
        self.device = 1
        self.pgid = 321
        self.lib = types.SimpleNamespace(proc_pidinfo=self.bsd, proc_pidfdinfo=self.vnode_reply)

    def group(self, pgid):
        if self.pending and (not self.confirmed):
            self.confirmed = True
            self.owned.allow.set()
            return {123, 124}
        if self.confirmed and self.mode in ('owned', 'escape', 'incarnation'):
            if self.mode != 'escape' and (not self.owned.reaped.wait(0.5)):
                raise RuntimeError('independent owned reap did not progress during sibling accounting')
            return {123}
        return {123, 124}

    def exited(self, pid):
        return pid == 124 and self.mode != 'escape' and self.owned.reaped.is_set()

    def process(self, pid, pgid):
        return self.raw_process(self, pid, pgid)

    def bsd(self, pid, flavor, arg, pointer, size):
        if pid == 124:
            self.identity_failures += 1
            self.pending = True
            self.owned.dead.set()
            if self.mode == 'clock':
                self.now += 0.7
            ctypes.set_errno(1 if self.mode == 'denied' else 3)
            return 1 if self.mode == 'short' else 0
        value = pointer._obj
        value.pid, value.pgid, value.start_sec, value.start_usec = (pid, self.pgid, 100, 1)
        if self.mode == 'incarnation' and self.confirmed:
            value.start_sec += 1
        ctypes.set_errno(0)
        return size

    def descriptors(self, pid):
        return {5: 1}

    def vnode(self, pid, fd):
        return self.raw_vnode(self, pid, fd)

    def vnode_reply(self, pid, fd, flavor, pointer, size):
        row = dict(dev=self.device, ino=700, mode=stat.S_IFREG | 384, nlink=0, birthtime=100, birthtimensec=1, generation=0, size=16384, blocks=32, mtime=100, mtimensec=1)
        for name, value in row.items():
            setattr(pointer._obj.vnode.stat, name, value)
        ctypes.set_errno(0)
        return size

    def census(self, argv, *, stdout, **kwargs):
        self.censuses += 1
        stdout.write(f'p123\nf5\ntREG\nD{self.device & 4294967295:x}\ni700\nk0\n'.encode())
        stdout.flush()
        return types.SimpleNamespace(returncode=0)

class OwnedSiblingExitChecks(unittest.TestCase):
    evidence_directory=TurnoverChecks.evidence_directory
    setUp=TurnoverChecks.setUp
    new_ledger=TurnoverChecks.new_ledger
    reopen=TurnoverChecks.reopen
    charge=TurnoverChecks.charge
    failed=TurnoverChecks.failed

    def owned_sample(self, mode, *, reaping=False):
        process=OwnedProcess()
        thread=threading.Thread(target=process.wait,daemon=True)
        if reaping:thread.start()
        query=Kernel(process,mode)
        query.pgid=456
        with patch.object(observation,'DarwinDescriptors',lambda:query),patch.object(allocation.subprocess,'run',query.census),patch.object(allocation,'_descriptor_state',self.state):
            try:
                return self.ledger.sample(native_observer=allocation.native_unlinked)
            finally:
                self.query=query
                if reaping:
                    thread.join(1)
                    self.assertFalse(thread.is_alive())
                    self.assertEqual(process.returncode,23)

    def test_owned_sibling_reap_allows_later_production_coverage_and_retains_growth(self):
        row = self.owned_sample('owned', reaping=True)
        evidence = row['native_descriptors'][0]
        self.assertEqual(evidence['topology_invalidations'][0]['topology']['confirmation_stage'], 'enumerated-esrch-pending')
        self.assertEqual(evidence['topology_invalidations'][0]['pending_members'], [123, 124])
        self.assertEqual(self.charge(), 16384)
        self.assertIsNotNone(self.ledger.get('native:123'))
        self.reopen()
        self.assertEqual(self.charge(), 16384)

    def test_live_esrch_and_escaped_sibling_refuse_without_losing_valid_growth(self):
        for mode in ('persistent', 'escape'):
            with self.subTest(mode=mode):
                self.state = observation.DescriptorObserverState()
                with self.assertRaises((TimeoutError, OSError)):
                    self.owned_sample(mode)
                self.failed()
                if mode == 'persistent':
                    self.assertEqual(self.query.identity_failures, 8)
                self.assertEqual(self.charge(), 16384)

    def test_owned_exit_does_not_hide_production_incarnation_or_denied_or_short_identity(self):
        for mode in ('incarnation', 'denied', 'short'):
            with self.subTest(mode=mode):
                self.state = observation.DescriptorObserverState()
                with self.assertRaises(OSError):
                    self.owned_sample(mode, reaping=mode == 'incarnation')
                self.failed()
                self.assertEqual(self.charge(), 16384)
