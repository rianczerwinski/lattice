"""Native descriptor regressions: pure kernel doubles, real accounting consumer.

No libproc query, native executable or process-group observation is performed.
Actual running-OS behavior is a separate installed qualification obligation.
"""
import ctypes
import stat
import time
from types import SimpleNamespace

import pytest

from lattice import backup_allocation as allocation, backup_observation as observation
from lattice.repository_operation import operation


def vnode(**changes):
    row = dict(dev=7, ino=11, mode=stat.S_IFREG | 0o600, nlink=0,
               birthtime=100, birthtimensec=123, generation=0,
               size=525, blocks=16, mtime=101, mtimensec=0,
               logical_bytes=525, allocated_bytes=8192)
    row.update(changes)
    return row


def evidence(files=(), **changes):
    now = time.monotonic()
    result = dict(state='observed-open-unlinked', coverage='complete', pgid=456,
                  processes=[[123, 456, 90, 0]], files=list(files),
                  holders=[[123,8,7,11],[123,10,7,11]] if files else [],
                  mapped_holders=[], mapping_measurements=[],
                  reference_coverage='lsof-unlinked-cross-check',
                  started_monotonic=now, finished_monotonic=now)
    result.update(changes)
    return result


class Kernel:
    """Only the declared metadata query seam; never substitutes accounting."""
    def __init__(self, defect=None, row=None):
        self.defect = defect
        self.row = vnode() if row is None else row
        self.calls = {}

    def step(self, name):
        self.calls[name] = self.calls.get(name, 0) + 1
        return self.calls[name]

    def group(self, pgid):
        return {123, 124} if self.step('group') == 2 and self.defect == 'membership' else {123}

    def process(self, pid, pgid):
        return [pid, pgid, 91 if self.step('process') == 2 and self.defect == 'pid-reuse' else 90, 0]

    def descriptors(self, pid):
        return {8: 1} if self.step('fds') == 2 and self.defect == 'fd-set' else {8: 1, 10: 1}

    def vnode(self, pid, fd):
        if self.defect == 'denied':
            raise PermissionError('planted vnode denial')
        row = dict(self.row)
        count = self.step(str(fd))
        if count == 2 and self.defect == 'fd-reuse':
            row['ino'] += 1
        if self.defect == 'linked-unlinked' and count == 1:
            row['nlink'] = 1
        return row


@pytest.fixture(autouse=True)
def no_os_observation(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail('pure descriptor regression attempted OS observation/dispatch')
    monkeypatch.setattr(ctypes, 'CDLL', forbidden)
    monkeypatch.setattr(allocation.subprocess, 'Popen', forbidden)
    monkeypatch.setattr(allocation.subprocess, 'run', forbidden)
    monkeypatch.setattr(observation.os, 'killpg', forbidden)


def test_real_observer_algorithm_measures_allocated_blocks_and_deduplicates():
    value = observation.observe_group_descriptors(456, query=Kernel('linked-unlinked'))
    assert len(value['files']) == 1  # Two FDs, one physical inode identity.
    row = value['files'][0]
    assert row['logical_bytes'] == 525
    assert row['allocated_bytes'] == 8192
    assert value['coverage'] != 'complete'
    with pytest.raises(OSError):
        observation.descriptor_allocations(value,456)
    complete=evidence(value['files'])
    assert observation.descriptor_allocations(complete, 456) == {(7, 11, observation.descriptor_birth(row)): 8192}


# FD-slot replacement now has whole-wrapper/ledger checks in
# test_backup_descriptor_turnover.py; an invalidated round is not a zero result.
@pytest.mark.parametrize('defect', ['membership', 'pid-reuse', 'fd-set', 'denied'])
def test_exit_reuse_or_missing_metadata_never_means_zero(defect):
    expected = observation.DescriptorTopologyInvalidation if defect in ('membership', 'fd-set') else OSError
    with pytest.raises(expected):
        observation.observe_group_descriptors(456, query=Kernel(defect))


@pytest.mark.parametrize('defect', ['missing-blocks', 'negative', 'wrong-group', 'missing-processes', 'missing-files', 'stale', 'false-linked'])
def test_false_or_missing_observation_refuses(defect):
    value = evidence([vnode()])
    if defect == 'missing-blocks':
        value['files'][0].pop('allocated_bytes')
    elif defect == 'negative':
        value['files'][0]['allocated_bytes'] = -1
    elif defect == 'wrong-group':
        value['pgid'] = 457
    elif defect == 'missing-processes':
        value.pop('processes')
    elif defect == 'missing-files':
        value.pop('files')
    elif defect == 'stale':
        value['started_monotonic'] -= 6
    else:
        value['files'][0]['nlink'] = 1
    with pytest.raises(OSError):
        observation.descriptor_allocations(value, 456)


@pytest.mark.parametrize('count', [-1, 0, 1, ctypes.sizeof(observation._FDInfo) * 8192])
def test_short_missing_saturated_fd_api_reply_refuses(count):
    query = observation.DarwinDescriptors.__new__(observation.DarwinDescriptors)
    query.lib = SimpleNamespace(proc_pidinfo=lambda *args: count)
    with pytest.raises(OSError):
        query.descriptors(123)


def test_false_empty_group_is_cross_checked(monkeypatch):
    query = observation.DarwinDescriptors.__new__(observation.DarwinDescriptors)
    query.lib = SimpleNamespace(proc_listpids=lambda *args: 0)
    monkeypatch.setattr(observation.os, 'killpg', lambda *args: None)
    with pytest.raises(OSError, match='contradicts live group'):
        query.group(456)
    def absent(*args):
        raise ProcessLookupError('planted independently absent group')
    monkeypatch.setattr(observation.os, 'killpg', absent)
    assert query.group(456) == set()


def test_empty_group_is_explicit_fresh_data_and_no_retirement_authority():
    class Empty(Kernel):
        def group(self, pgid):
            return set()
    value = observation.observe_group_descriptors(456, query=Empty())
    assert value['processes'] == [] and value['files'] == []
    assert observation.descriptor_allocations(evidence([],processes=[]), 456) == {}
    # The observer does not emit a process-settlement claim.
    assert 'settled' not in value


def test_measurement_clock_does_not_restart():
    ticks = iter([10.0, 10.1, 12.0])
    with pytest.raises(TimeoutError):
        observation.observe_group_descriptors(456, query=Kernel(), clock=lambda: next(ticks))


@pytest.fixture
def ledger(tmp_path):
    repository = tmp_path/'repository'; repository.mkdir()
    control = tmp_path/'control'; control.mkdir()
    with operation(repository) as lease:
        value = allocation.AllocationLedger(tmp_path/'ledger', roots={repository:'native-repository', control:'control'},
                                           execution='descriptor-regression', lease=lease, repository=repository)
        for _ in range(20):
            if value.inventory_step():
                break
        else:
            pytest.fail('tiny inventory did not seal')
        try:
            yield value
        finally:
            value.close()


def native_rows(ledger, files):
    row = dict(home=str(ledger.repository), pgid=456)
    # Persist only planted registration metadata; no process is launched/observed.
    ledger.put('native:123', __import__('json').dumps(row))
    return ledger.sample(native_observer=lambda pgid, home: evidence(files))


def total_growth(value):
    return sum(row['positive_growth_bytes'] for domain,row in value['domains'].items() if domain != 'control')


def test_actual_ledger_charges_once_retains_highwater_and_separates_new_birth(ledger):
    first = native_rows(ledger, [vnode(), vnode()])
    assert first['native_open_unlinked'] == 'fully-charged'
    assert first['domains']['native-temporary']['positive_growth_bytes'] == 8192
    # Neither shrinkage nor a later stable empty group spends the highwater.
    native_rows(ledger, [vnode(size=1, blocks=1, logical_bytes=1, allocated_bytes=512)])
    assert total_growth(native_rows(ledger, [])) == 8192
    changed = vnode(birthtime=200)
    assert total_growth(native_rows(ledger, [changed])) == 16384


@pytest.mark.parametrize('nanoseconds', [False, True])
def test_named_to_unlinked_and_back_uses_one_growth_identity(ledger, monkeypatch, nanoseconds):
    # Exercise both executing-interpreter schemas, including Python 3.14's ns.
    stat_type = SimpleNamespace(st_birthtime_ns=None) if nanoseconds else SimpleNamespace()
    monkeypatch.setattr(observation, 'os', SimpleNamespace(stat_result=stat_type))
    dev = ledger.repository.stat().st_dev
    info = SimpleNamespace(st_dev=dev, st_ino=11, st_birthtime=100 + 123 * 1e-9,
                           st_mode=stat.S_IFREG | 0o600, st_size=525, st_blocks=16)
    if nanoseconds:
        info.st_birthtime_ns = 100000000123
    path = ledger.repository/'planted-name'
    ledger._record(path, 'native-repository', info=info)
    assert total_growth(native_rows(ledger, [vnode(dev=dev)])) == 8192
    # The same identity is seen by a later named writer; no second charge.
    ledger._record(path, 'native-repository', info=info)
    assert total_growth(native_rows(ledger, [])) == 8192


def test_wrapper_preserves_pid_and_exact_birth_fences_across_samples(tmp_path, monkeypatch):
    def census(argv,**kw):
        kw['stdout'].write(b'p123\nf8\ntREG\nD7\ni11\nk0\nf10\ntREG\nD7\ni11\nk0\n')
        return SimpleNamespace(returncode=0)
    monkeypatch.setattr(allocation.subprocess,'run',census)
    row = vnode()
    monkeypatch.setattr(observation, 'observe_group_descriptors', lambda pgid, **_: evidence([row]))
    first = allocation.native_unlinked(456, tmp_path)
    assert first['files'][0]['allocated_bytes'] == 8192
    monkeypatch.setattr(observation, 'observe_group_descriptors', lambda pgid, **_: evidence([row], processes=[[123,456,91,0]]))
    with pytest.raises(OSError, match='PID reused'):
        allocation.native_unlinked(456, tmp_path)
    assert 'PID reused' in (tmp_path/'allocation-lsof.err').read_text()


def test_same_float_birth_cannot_alias_distinct_exact_births(monkeypatch):
    monkeypatch.setattr(observation, 'os', SimpleNamespace(stat_result=SimpleNamespace()))
    first = vnode(birthtime=1800000000, birthtimensec=1)
    second = vnode(birthtime=1800000000, birthtimensec=2)
    assert observation.descriptor_birth(first) == observation.descriptor_birth(second)
    with pytest.raises(OSError, match='ambiguous native birth'):
        observation.descriptor_allocations(evidence([first,second]), 456)


@pytest.mark.parametrize('fd', ['fp.8','cwd'])
def test_unsupported_reference_classes_refuse(fd):
    with pytest.raises(OSError,match='unsupported/unmeasured'):
        observation.unlinked_references(('p123\nf'+fd+'\ntREG\nD7\ni11\nk0\n').encode())


@pytest.mark.parametrize('fd', ['txt', 'mem'])
def test_mapping_reference_classification_requires_separate_measurement(fd):
    references = observation.unlinked_references(('p123\nf'+fd+'\ntREG\nD7\ni11\nk0\n').encode())
    assert references == {(123, 'mapping', 7, 11)}
    with pytest.raises(OSError):
        observation.descriptor_allocations(dict(references=references), 456)


@pytest.mark.parametrize('raw', [b'p123\nf8\ntREG\nk0\n',b'p123\n',b'p123\nf8\ntREG\nD7\ni11\nk0\nk0\n'])
def test_missing_or_malformed_broad_reference_census_refuses(raw):
    with pytest.raises(OSError):
        observation.unlinked_references(raw)


def test_wrapper_requires_broad_reference_coverage(tmp_path,monkeypatch):
    monkeypatch.setattr(observation,'observe_group_descriptors',lambda pgid, **_:evidence([vnode()]))
    def mismatch(argv,**kw):
        kw['stdout'].write(b'p123\nf8\ntREG\nD7\ni12\nk0\n')
        return SimpleNamespace(returncode=0)
    monkeypatch.setattr(allocation.subprocess,'run',mismatch)
    with pytest.raises(OSError,match='eight complete rounds'):
        allocation.native_unlinked(456,tmp_path)


def test_logical_size_does_not_replace_allocated_blocks():
    row=vnode(size=65536,blocks=1,logical_bytes=65536,allocated_bytes=512)
    sample=observation.observe_group_descriptors(456,query=Kernel(row=row))
    assert sample['files'][0]['allocated_bytes'] == 512
    assert observation.descriptor_allocations(evidence(sample['files']),456)[(7,11,observation.descriptor_birth(row))] == 65536


def test_native_birth_precision_collision_across_homes_retains_prior_charge(ledger, monkeypatch):
    monkeypatch.setattr(observation, 'os', SimpleNamespace(stat_result=SimpleNamespace()))
    first=vnode(birthtime=1800000000,birthtimensec=1)
    second=vnode(birthtime=1800000000,birthtimensec=2)
    native_rows(ledger,[first])
    with pytest.raises(OSError,match='ambiguous native birth across allocation'):
        native_rows(ledger,[second])
    assert ledger.last is None
    assert ledger.db.execute("SELECT growth FROM totals WHERE domain='native-temporary'").fetchone()[0] == 8192


@pytest.mark.parametrize('count',[0,1,175])
def test_zero_and_short_vnode_api_response_refuses(count):
    query=observation.DarwinDescriptors.__new__(observation.DarwinDescriptors)
    query.lib=SimpleNamespace(proc_pidfdinfo=lambda *args:count)
    with pytest.raises(OSError,match='vnode metadata unavailable/short'):
        query.vnode(123,8)


def test_zero_group_failure_never_becomes_empty(monkeypatch):
    def failed(*args):
        ctypes.set_errno(1)
        return 0
    query=observation.DarwinDescriptors.__new__(observation.DarwinDescriptors)
    query.lib=SimpleNamespace(proc_listpids=failed)
    with pytest.raises(OSError,match='enumeration failed'):
        query.group(456)


def test_nanosecond_birth_preserves_distinct_inode_births(monkeypatch):
    monkeypatch.setattr(observation, 'os', SimpleNamespace(stat_result=SimpleNamespace(st_birthtime_ns=None)))
    rows = [vnode(birthtime=1800000000, birthtimensec=n) for n in (1,2)]
    amounts = observation.descriptor_allocations(evidence(rows),456)
    assert set(key[2] for key in amounts) == {'1800000000000000001','1800000000000000002'}


def raw_census(argv, **kw):
    kw['stdout'].write(b'p123\nf8\ntREG\nD7\ni11\nk0\nf10\ntREG\nD7\ni11\nk0\n')
    return SimpleNamespace(returncode=0)


def test_failed_raw_census_does_not_destroy_success_history(tmp_path, monkeypatch):
    observer = observation.DescriptorObserverState()
    monkeypatch.setattr(observation,'observe_group_descriptors',lambda pgid, **_:evidence([vnode()]))
    monkeypatch.setattr(allocation.subprocess,'run',raw_census)
    allocation.native_unlinked(456,tmp_path,observer=observer)
    original = dict(observer.history)
    def failed(argv,**kw):
        kw['stdout'].write(b'raw failure, not JSON\n')
        kw['stderr'].write(b'planted lsof denial\n')
        return SimpleNamespace(returncode=2)
    monkeypatch.setattr(allocation.subprocess,'run',failed)
    with pytest.raises(OSError,match='census unavailable'):
        allocation.native_unlinked(456,tmp_path,observer=observer)
    assert observer.history == original
    assert (tmp_path/'allocation-lsof.out').read_bytes() == b'raw failure, not JSON\n'
    monkeypatch.setattr(allocation.subprocess,'run',raw_census)
    recovered = allocation.native_unlinked(456,tmp_path,observer=observer)
    assert recovered['seen_processes'] == {'123':[123,456,90,0]}
    # Failure did not consume or reset the original PID fence.
    monkeypatch.setattr(observation,'observe_group_descriptors',lambda pgid, **_:evidence([vnode()],processes=[[123,456,91,0]]))
    with pytest.raises(OSError,match='PID reused'):
        allocation.native_unlinked(456,tmp_path,observer=observer)


def test_success_history_is_immutable_and_failed_pin_merge_is_not_published(tmp_path,monkeypatch):
    observer = observation.DescriptorObserverState()
    monkeypatch.setattr(allocation.subprocess,'run',raw_census)
    monkeypatch.setattr(observation,'observe_group_descriptors',lambda pgid, **_:evidence([vnode()]))
    returned = allocation.native_unlinked(456,tmp_path,observer=observer)
    original = dict(observer.history)
    returned['seen_processes']['123'][2] = 999
    # This pass adds a PID before encountering a conflicting previously seen PID.
    monkeypatch.setattr(observation,'observe_group_descriptors',lambda pgid, **_:evidence([vnode()],processes=[[124,456,92,0],[123,456,91,0]]))
    with pytest.raises(OSError,match='PID reused'):
        allocation.native_unlinked(456,tmp_path,observer=observer)
    assert observer.history == original
    monkeypatch.setattr(observation,'observe_group_descriptors',lambda pgid, **_:evidence([vnode()]))
    assert allocation.native_unlinked(456,tmp_path,observer=observer)['seen_processes'] == {'123':[123,456,90,0]}


def test_independent_observers_never_read_each_others_diagnostics_as_history(tmp_path,monkeypatch):
    left,right = observation.DescriptorObserverState(),observation.DescriptorObserverState()
    monkeypatch.setattr(allocation.subprocess,'run',raw_census)
    monkeypatch.setattr(observation,'observe_group_descriptors',lambda pgid, **_:evidence([vnode()]))
    allocation.native_unlinked(456,tmp_path,observer=left)
    left_history = dict(left.history)
    monkeypatch.setattr(observation,'observe_group_descriptors',lambda pgid, **_:evidence([vnode()],processes=[[123,456,91,0]]))
    allocation.native_unlinked(456,tmp_path,observer=right)
    assert left.history == left_history
    with pytest.raises(OSError,match='PID reused'):
        allocation.native_unlinked(456,tmp_path,observer=left)
    assert allocation.native_unlinked(456,tmp_path,observer=right)['seen_processes']['123'][2] == 91


def test_observer_rejects_fork_inherited_history(tmp_path):
    observer = observation.DescriptorObserverState()
    observer.pid += 1
    with pytest.raises(OSError,match='another process'):
        allocation.native_unlinked(456,tmp_path,observer=observer)


def test_independent_observers_serialize_raw_censuses(tmp_path,monkeypatch):
    # Real flock, distinct file descriptions, concurrent threads; no OS census.
    import threading
    from concurrent.futures import ThreadPoolExecutor
    first_entered, second_trying, release = threading.Event(),threading.Event(),threading.Event()
    counts = {'left':0,'right':0}
    def census(argv,**kw):
        side = threading.current_thread().name.split('_')[0]
        counts[side] += 1
        if side == 'left' and counts[side] == 1:
            first_entered.set()
            assert release.wait(1)
            assert counts['right'] == 0
        return raw_census(argv,**kw)
    monkeypatch.setattr(allocation.subprocess,'run',census)
    monkeypatch.setattr(observation,'observe_group_descriptors',lambda pgid, **_:evidence([vnode()]))
    left,right=observation.DescriptorObserverState(),observation.DescriptorObserverState()
    original_flock=allocation.fcntl.flock
    def flock(fd,flags):
        try:
            return original_flock(fd,flags)
        except BlockingIOError:
            if threading.current_thread().name.startswith('right'):
                second_trying.set()  # Actual contention, not scheduler arrival.
            raise
    monkeypatch.setattr(allocation.fcntl,'flock',flock)
    with ThreadPoolExecutor(1,thread_name_prefix='left') as a, ThreadPoolExecutor(1,thread_name_prefix='right') as b:
        f=a.submit(allocation.native_unlinked,456,tmp_path,observer=left)
        assert first_entered.wait(1)
        g=b.submit(allocation.native_unlinked,456,tmp_path,observer=right)
        try:
            assert second_trying.wait(0.5)
        finally:
            release.set()
        assert f.result()['seen_processes'] == g.result()['seen_processes']
    assert counts == {'left':2,'right':2}


def test_diagnostic_lock_wait_does_not_refresh_measurement_start(tmp_path,monkeypatch):
    observer=observation.DescriptorObserverState()
    ticks=iter([10.,10.,10.5,12.1])
    # Only the governing measurement clock is replaced; no kernel observation.
    monkeypatch.setattr(allocation,'time',SimpleNamespace(monotonic=lambda:next(ticks),sleep=lambda t:None))
    def busy(*args):raise BlockingIOError('planted observer contention')
    monkeypatch.setattr(allocation.fcntl,'flock',busy)
    with pytest.raises(TimeoutError,match='exceeded two seconds'):
        allocation.native_unlinked(456,tmp_path,observer=observer)
    assert not observer.history


def test_exact_birth_and_generation_fence_survives_failed_census(tmp_path,monkeypatch):
    observer=observation.DescriptorObserverState()
    monkeypatch.setattr(allocation.subprocess,'run',raw_census)
    monkeypatch.setattr(observation,'observe_group_descriptors',lambda pgid, **_:evidence([vnode(generation=0)]))
    allocation.native_unlinked(456,tmp_path,observer=observer)
    original=dict(observer.history)
    def failed(argv,**kw):
        kw['stdout'].write(b'not reference metadata')
        return SimpleNamespace(returncode=2)
    monkeypatch.setattr(allocation.subprocess,'run',failed)
    with pytest.raises(OSError,match='census unavailable'):
        allocation.native_unlinked(456,tmp_path,observer=observer)
    monkeypatch.setattr(allocation.subprocess,'run',raw_census)
    monkeypatch.setattr(observation,'observe_group_descriptors',lambda pgid, **_:evidence([vnode(generation=1)]))
    with pytest.raises(OSError,match='ambiguous native inode birth'):
        allocation.native_unlinked(456,tmp_path,observer=observer)
    assert observer.history == original


def test_timed_out_flight_remains_poisoned_across_homes(tmp_path,monkeypatch):
    observer=observation.DescriptorObserverState()
    monkeypatch.setattr(allocation.subprocess,'run',raw_census)
    class NeverReady:
        def __init__(self,observe):self.pending=None;self.closed=False
        def start(self,now):
            self.pending={'ready':SimpleNamespace(wait=lambda timeout:False,is_set=lambda:False)}
        def close(self):self.closed=True;self.pending=None
    monkeypatch.setattr(observation,'ObservationFlight',NeverReady)
    with pytest.raises(TimeoutError,match='after two seconds'):
        allocation.native_unlinked(456,tmp_path,observer=observer)
    other=tmp_path/'other';other.mkdir()
    with pytest.raises(OSError,match='previously timed out'):
        allocation.native_unlinked(456,other,observer=observer)
    assert not observer.history
    assert len(observer.flights) == 1
