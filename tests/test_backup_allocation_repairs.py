"""Allocation review regressions: bounded work and distinct retained spills."""
from pathlib import Path
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import patch
import os,tempfile,time,unittest
from lattice import backup_allocation as a
from lattice.repository_operation import operation
from lattice.snapshot_index import JobResources

@contextmanager
def spill_descriptors(*streams):
    """Recorded kernel link count only; never unlink a real fixture file."""
    original_scan,original_stat=os.scandir,os.fstat
    descriptors={stream.fileno() for stream in streams}
    def scan(path):
        if path=='/dev/fd':
            class Entries:
                def __enter__(self):return iter(SimpleNamespace(name=str(fd)) for fd in descriptors)
                def __exit__(self,*args):pass
            return Entries()
        return original_scan(path)
    def fstat(fd):
        info=original_stat(fd)
        if fd not in descriptors:return info
        fields={name:getattr(info,name) for name in dir(info) if name.startswith('st_')}
        fields['st_nlink']=0
        return SimpleNamespace(**fields)
    with patch.object(os,'scandir',scan),patch.object(os,'fstat',fstat):yield

class Repairs(unittest.TestCase):
    def setUp(self):
        self.root=Path(tempfile.mkdtemp(prefix='review-repairs-',dir=os.environ.get('LATTICE_TEST_EVIDENCE'))).resolve()
        self.repo=self.root/'repo';self.control=self.root/'control'
        self.repo.mkdir();self.control.mkdir()
    def ledger(self,lease,resources):
        return a.observed_operation(self.repo,self.control,lease,execution='repairs',resources=resources)
    def test_copy_settlement_has_bounded_directory_visits_and_commits(self):
        for i in range(80):(self.repo/str(i)).mkdir()
        resources=JobResources(max_spool_bytes=32*1024*1024)
        with operation(self.repo) as lease,self.ledger(lease,resources) as ledger:
            statements=[];visits=[]
            ledger.db.set_trace_callback(statements.append)
            original=Path.lstat
            def lstat(path,*args,**kwargs):
                if path.parent==self.repo or path==self.repo:visits.append(path)
                return original(path,*args,**kwargs)
            # Exclude wall-clock checkpoint variability: the active batch is
            # below the finite 256-event bound; final sampling must drain it.
            ledger.last_tick=time.monotonic()+60
            with patch.object(Path,'lstat',lstat):
                for i in range(40):
                    p=self.control/('copy-'+str(i));ledger.watch(p)
                    p.write_bytes(b'x'*8192);ledger.settle(p)
                self.assertEqual(visits,[],'file settlement walked retained directories')
                self.assertEqual(sum(x=='COMMIT' for x in statements),0,'per-file durable commits')
                ledger.tick(force=True)
            self.assertLessEqual(len(visits),2*81)
            self.assertLessEqual(sum(x=='COMMIT' for x in statements),3)
            self.assertGreaterEqual(ledger.last['domains']['control']['positive_growth_bytes'],40*8192)
            self.assertFalse(ledger.pending)
    def test_anonymous_closure_restart_and_distinct_spill_accumulate(self):
        first=self.root/'spill-one';second=self.root/'spill-two'
        first.write_bytes(b'a'*65536);second.write_bytes(b'b'*98304)
        with operation(self.repo) as lease:
            baseline=None
            for index,path in enumerate((first,second)):
                resources=JobResources(max_spool_bytes=32*1024*1024)
                with self.ledger(lease,resources) as ledger:
                    if baseline is not None:self.assertEqual(ledger.baseline,baseline)
                    baseline=ledger.baseline
                    ledger.last_tick=time.monotonic()+60
                    with path.open('rb') as stream,spill_descriptors(stream):resources.sample()
                    # The descriptor observation was buffered before closure.
                    # A later zero-anonymous observation cannot erase it.
                    ledger.tick(force=True)
                    amount=ledger.last['domains']['metadata']['positive_growth_bytes']
                    self.assertGreaterEqual(amount,65536 if index==0 else 65536+98304)
                    ledger.tick(force=True)
                    self.assertEqual(ledger.last['domains']['metadata']['positive_growth_bytes'],amount)
    def test_finite_event_bound_flushes_without_a_full_sample_per_file(self):
        resources=JobResources(max_spool_bytes=32*1024*1024)
        with operation(self.repo) as lease,self.ledger(lease,resources) as ledger:
            ledger.last_tick=time.monotonic()+60
            with patch.object(ledger,'sample',wraps=ledger.sample) as sample:
                for i in range(90):
                    p=self.control/str(i);ledger.watch(p);p.write_bytes(b'x');ledger.settle(p)
                self.assertGreater(sample.call_count,0)
                self.assertLessEqual(sample.call_count,2)
                self.assertLess(len(ledger.pending),256)

    def test_forced_phase_guard_observes_growth_inside_throttle_window(self):
        from lattice.backup_pressure import PhasePressure
        from lattice.snapshot_index import SnapshotResourceRefusal
        resources=JobResources(max_spool_bytes=32*1024*1024)
        with operation(self.repo) as lease,self.ledger(lease,resources) as ledger:
            guard=PhasePressure(self.control,growth_bytes=4*1024*1024,min_free_bytes=0)
            ledger.last_tick=time.monotonic()+60
            (self.control/'just-written').write_bytes(b'x'*(5*1024*1024))
            with self.assertRaisesRegex(SnapshotResourceRefusal,'owned growth budget'):
                guard.check(force=True)

    def test_atomic_supervisor_replacements_retain_each_allocation(self):
        from lattice import backup_worker as worker
        resources=JobResources(max_spool_bytes=32*1024*1024)
        with operation(self.repo) as lease,self.ledger(lease,resources) as ledger:
            ledger.last_tick=time.monotonic()+60
            before=ledger.last['domains']['control']['positive_growth_bytes']
            for index in range(6):worker._atomic(self.control/'status.json',{'value':'x'*16384,'index':index})
            ledger.tick(force=True)
            self.assertGreaterEqual(ledger.last['domains']['control']['positive_growth_bytes']-before,6*16384)
