"""Raw syscall schedules through the real flight, wrapper and SQLite consumer.

No native library, executable or signal runs. Ordinary product imports make
this regression independent of the source-repair directory. These schedules
establish synthetic behavior only, not installed Darwin lifecycle coverage.
"""
import ctypes
import json
import time
from types import SimpleNamespace

import pytest

from lattice import backup_allocation as allocation
from lattice import backup_observation as observation
from lattice.repository_operation import operation


PID, GROUP = 123, 120
ROW = dict(dev=17, ino=73, mode=0o100600, nlink=0, birthtime=1600000000,
           birthtimensec=123456789, generation=4, size=65536, blocks=160,
           mtime=1600000000, mtimensec=0)
RAW_MAPPING = b'p123\nftxt\ntREG\nD0x11\ni73\nk0\n'


class RawKernel:
    """Substitute syscall replies without replacing adapter classification."""
    def __init__(self, mode):
        self.mode = mode
        self.walks = self.censuses = self.exits = 0
        self.now = time.monotonic()
        self.events = []

    def adapter(self):
        # Bypass only platform/library acquisition. All five metadata methods
        # below are the production DarwinDescriptors methods, including process.
        value = observation.DarwinDescriptors.__new__(observation.DarwinDescriptors)
        value.lib = SimpleNamespace(proc_listpids=self.listpids,
            proc_pidinfo=self.pidinfo, proc_pidfdinfo=self.pidfdinfo)
        value.mapping_diagnostics = []
        value.mapping_diagnostics_total = 0
        value.mapping_diagnostics_bytes = 2
        return value

    def listpids(self, flavor, group, pointer, size):
        assert (flavor, group) == (2, GROUP)
        self.events.append(('group', self.walks))
        if self.mode == 'escape' and self.walks >= 2:
            ctypes.set_errno(0)
            return 0
        # Deliberately stale in both the confirmation and final censuses.
        pointer[0] = PID
        ctypes.set_errno(0)
        return ctypes.sizeof(ctypes.c_int)

    def pidinfo(self, pid, flavor, cursor, pointer, size):
        assert pid == PID
        ctypes.set_errno(0)
        if flavor == 3:
            self.events.append(('identity', self.walks))
            if self.walks >= 2:
                self.events.append(('fault', self.mode))
                if self.mode in ('clock', 'below-clock'):
                    self.now += 2.0 if self.mode == 'clock' else 0.8
                if self.mode != 'reused':
                    ctypes.set_errno(1 if self.mode == 'denied-identity' else 3)
                    return 1 if self.mode == 'short-identity' else 0
            value = pointer._obj
            value.pid, value.pgid = pid, GROUP
            value.start_sec = 102 if self.mode == 'reused' and self.walks >= 2 else 101
            value.start_usec = 2
            return size
        if flavor == 1:
            pointer[0].fd = 7
            pointer[0].kind = 1 if self.mode == 'fd-only' else 6
            return ctypes.sizeof(observation._FDInfo)
        assert flavor == 8
        if cursor == 0:
            self.walks += 1
            self.events.append(('mapping-walk', self.walks))
        value = pointer._obj
        if self.walks == 1 and self.mode not in ('unmeasured', 'fd-only'):
            # Two mapping slots reference one allocation; region lengths must
            # never be added as independent charges.
            if cursor == 0:
                address, offset = 4096, 0
            elif cursor == 69632:
                address, offset = 131072, 65536
            else:
                ctypes.set_errno(22)
                return 0
            value.region.address, value.region.size = address, 65536
            value.region.offset = offset
            for name, amount in ROW.items():
                setattr(value.vnodepath.vnode.stat, name, amount)
            return size
        if cursor == 0:
            # A real, progressing anonymous region ends the replacement walk
            # without granting backing-vnode measurement authority.
            value.region.address, value.region.size = 4096, 4096
            return size
        ctypes.set_errno(22)
        return 0

    def pidfdinfo(self, pid, fd, flavor, pointer, size):
        assert (pid, fd, flavor) == (PID, 7, 1)
        for name, amount in ROW.items():
            setattr(pointer._obj.vnode.stat, name, amount)
        ctypes.set_errno(0)
        return size

    def existence(self, pid, signal):
        assert (pid, signal) == (PID, 0)
        self.exits += 1
        self.events.append(('existence', self.exits))
        if self.mode == 'denied-existence':
            raise PermissionError(1, 'planted independent existence denial')
        if self.mode in ('live', 'escape') or (self.mode == 'final-live' and self.exits > 1):
            return
        raise ProcessLookupError(3, 'planted independent absence')

    def group_existence(self, group, signal):
        assert (group, signal) == (GROUP, 0)
        assert self.mode == 'escape'
        raise ProcessLookupError(3, 'planted old group absent')

    def census(self, argv, *, stdout, **kwargs):
        assert argv == ['/usr/sbin/lsof', '-nP', '-a', '-g', str(GROUP), '+L1', '-F', 'pftDik']
        assert 0 < kwargs['timeout'] <= 2.0
        self.censuses += 1
        self.events.append(('lsof', self.censuses))
        raw = RAW_MAPPING if self.censuses == 1 or self.mode == 'unmatched' else b''
        stdout.write(raw)
        stdout.flush()
        return SimpleNamespace(returncode=0 if raw else 1)


@pytest.fixture
def consumer(tmp_path, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail('synthetic stale-departure check attempted native execution')
    monkeypatch.setattr(ctypes, 'CDLL', forbidden)
    monkeypatch.setattr(allocation.subprocess, 'Popen', forbidden)
    monkeypatch.setattr(allocation.subprocess, 'run', forbidden)
    monkeypatch.setattr(observation.os, 'kill', forbidden)
    monkeypatch.setattr(observation.os, 'killpg', forbidden)
    repository = tmp_path / 'repository'
    repository.mkdir()
    control = tmp_path / 'control'
    (control / 'command').mkdir(parents=True)
    with operation(repository) as lease:
        def opened():
            ledger = allocation.AllocationLedger(tmp_path / 'ledger',
                roots={repository: 'native-repository', control: 'control'},
                execution='stale-departure', lease=lease, repository=repository,
                persistent_journal=True)
            for _ in range(20):
                if ledger.inventory_step():
                    break
            else:
                ledger.close()
                pytest.fail('tiny synthetic baseline did not seal')
            if ledger.get('native:123') is None:
                ledger.put('native:123', json.dumps(dict(home=str(control / 'command'), pgid=GROUP)))
                ledger.db.commit()
            return ledger
        holder = SimpleNamespace(ledger=opened(), opened=opened,
            state=observation.DescriptorObserverState())
        try:
            yield holder
        finally:
            holder.ledger.close()


def sample(consumer, monkeypatch, mode):
    kernel = RawKernel(mode)
    adapter = kernel.adapter()
    # Replace library acquisition with the real adapter instance. Its production
    # process method still classifies exact zero vs short replies.
    monkeypatch.setattr(observation, 'DarwinDescriptors', lambda: adapter)
    monkeypatch.setattr(observation.os, 'kill', kernel.existence)
    monkeypatch.setattr(observation.os, 'killpg', kernel.group_existence)
    monkeypatch.setattr(allocation.subprocess, 'run', kernel.census)
    monkeypatch.setattr(allocation, '_descriptor_state', consumer.state)
    if mode in ('clock', 'below-clock'):
        monkeypatch.setattr(allocation.time, 'monotonic', lambda: kernel.now)
    consumer.kernel = kernel
    return consumer.ledger.sample(native_observer=allocation.native_unlinked)


def charges(consumer):
    return consumer.ledger.db.execute('SELECT amount FROM growth WHERE dev=17 AND ino=73').fetchall()


def reopen(consumer):
    consumer.ledger.close()
    consumer.ledger = consumer.opened()


@pytest.mark.parametrize('mode', ['departed', 'below-clock'])
def test_measured_mapping_stale_esrch_complete_retains_one_charge_after_reopen(consumer, monkeypatch, mode):
    value = sample(consumer, monkeypatch, mode)
    evidence = value['native_descriptors'][0]
    assert ('fault', mode) in consumer.kernel.events
    assert consumer.kernel.exits == 2  # Initial and final independent confirmation.
    assert evidence['coverage'] == 'complete'
    assert evidence['files'] == []
    assert evidence['processes'] == []
    assert evidence['lsof_before'] == evidence['lsof_after'] == ''
    assert len(evidence['topology_invalidations']) == 1
    assert evidence['topology_invalidations'][0]['reason'] == 'native mapped region set changed'
    departure, = evidence['confirmed_departures']
    assert departure['before'] == departure['after'] == [PID]
    assert departure['errno'] == 3 and departure['exit_confirmed'] is True
    attributed = [row for batch in evidence['measurements'] for row in batch['mapping_measurements']]
    assert attributed == [dict(process=[PID, GROUP, 101, 2],
        allocation=[17, 73, 1600000000, 123456789, 4])]
    assert charges(consumer) == [(81920,)]
    assert consumer.state.history
    reopen(consumer)
    assert charges(consumer) == [(81920,)]


@pytest.mark.parametrize('mode, reason', [
    ('live', 'eight complete rounds'),
    ('denied-existence', 'independent existence denial'),
    ('denied-identity', 'identity unavailable/short'),
    ('short-identity', 'identity unavailable/short'),
    ('reused', 'incarnation changed during topology retry'),
    ('escape', 'departure without confirmed exit'),
    ('final-live', 'confirmed departure contradicted'),
    ('unmeasured', 'disappeared native mapping has no backing allocation measurement'),
    ('fd-only', 'disappeared native mapping has no backing allocation measurement'),
    ('unmatched', 'eight complete rounds'),
    ('clock', 'two seconds'),
])
def test_unconfirmed_or_unmeasured_departure_refuses_without_erasing_maxima(consumer, monkeypatch, mode, reason):
    with pytest.raises(OSError, match=reason) as caught:
        sample(consumer, monkeypatch, mode)
    kernel = consumer.kernel
    assert kernel.walks >= 2
    assert consumer.ledger.last is None
    assert consumer.ledger.get('native:123') is not None
    assert not consumer.state.history
    expected = [] if mode == 'unmeasured' else [(81920,)]
    assert charges(consumer) == expected
    reopen(consumer)
    assert charges(consumer) == expected
    if mode == 'short-identity':
        assert kernel.exits == 0  # Nonzero short ESRCH is never departure evidence.
    if mode == 'live':
        assert len(caught.value.topology_invalidations) == 8
        assert caught.value.topology_invalidations[-1]['topology']['exit_confirmed'] is False


def test_six_second_consumption_clock_is_not_reset(consumer):
    with consumer.ledger.observation(started=time.monotonic() - 6.01):
        with pytest.raises(OSError):
            consumer.ledger.sample(native_observer=allocation.native_unlinked)
    assert consumer.ledger.last is None
    assert not consumer.state.history
    assert charges(consumer) == []
