"""Ordinary outer lifecycle, real ledger/exclusion, recorded child/native seam."""
from pathlib import Path
from contextlib import ExitStack
from dataclasses import asdict
from types import SimpleNamespace
from unittest.mock import patch
import io,json,os,tempfile,time,unittest
from lattice import backup_worker as w, backup_allocation as a, backup_repository as b
from lattice.repository_operation import operation
from lattice.snapshot_index import JobResources
from lattice.snapshot_capture import CaptureLimits

class Outer(unittest.TestCase):
    def setUp(self):
        self.root=Path(tempfile.mkdtemp(prefix='outer-',dir=os.environ.get('LATTICE_TEST_EVIDENCE'))).resolve()
        self.repo=self.root/'repo';self.control=self.root/'control';self.source=self.root/'source';self.home=self.root/'job';self.attempt=self.home/'attempts'/'first'
        for p in (self.repo,self.control,self.source,self.attempt,self.home/'tmp'):p.mkdir(parents=True,exist_ok=True)
        (self.repo/'retained').write_bytes(b'z'*16384)
        self.limits=w.WorkerLimits(wall_seconds=30,poll_seconds=.01,observation_seconds=.01,max_volume_growth_bytes=32*1024*1024)
        self.request={'backend':{'kind':b.KIND,'repository':str(self.repo),'control':str(self.control)},'job_id':'fixture','source':str(self.source),'limits':asdict(self.limits),'capture_limits':asdict(CaptureLimits(min_free_bytes=10,max_spool_bytes=16*1024*1024))}
        w._atomic(self.home/'request.json',self.request)
        self.checks=[]
    def run_outer(self,mode='normal'):
        owner=self
        original_clock=time.monotonic
        clock_offset=[0]
        class Stdin:
            def write(self,data):owner.checks.append('gate')
            def flush(self):pass
            def close(self):pass
        class Child:
            pid=32123;returncode=None;stdin=Stdin();calls=0
            def poll(self):
                self.calls+=1
                if self.calls==4:
                    if mode=='deadline':clock_offset[0]=owner.limits.wall_seconds+1
                    ledger=a.current();owner.assertIsNotNone(ledger)
                    owner.assertTrue(ledger.baseline)
                    owner.assertEqual(ledger.lease.validate(owner.repo),ledger.lease.fd)
                    # Simulate concrete child resources and named native outputs.
                    sampled=time.monotonic()
                    ledger.put('resources:'+str(self.pid),json.dumps({'started_monotonic':sampled,'sampled_monotonic':sampled}))
                    (owner.control/'native-work').write_bytes(b'z'*32768)
                if self.calls>=8:
                    # After the last child-side sample/context, result/log files
                    # still allocate: outer final sampling must see these.
                    (owner.attempt/'after-child').write_bytes(b'x'*(33*1024*1024 if mode=='final-growth' else 32768))
                    w._atomic(owner.attempt/'result.json',{'valid':True})
                    self.returncode=0
                return self.returncode
            def wait(self):return self.returncode
            def terminate(self):self.returncode=-15
            def kill(self):self.returncode=-9
        child=Child();free=[2*1024**3]
        original_settle=a.AllocationLedger.settle
        original_atomic=w._atomic
        writing=[False]
        def atomic(*args,**kwargs):
            if mode=='failure-report-disk' and kwargs.get('observe') is False and owner.checks and child.returncode is None:
                raise OSError('planted diagnostic write failure')
            writing[0]=True
            try:return original_atomic(*args,**kwargs)
            finally:writing[0]=False
        def settle(ledger,*args,**kwargs):
            # Fail the accounting boundary of the status write itself. Polling
            # cadence can change without removing the diagnostic failure path.
            if mode in {'accounting-failure','failure-report-disk'} and writing[0] and owner.checks and child.returncode is None:
                raise TimeoutError('planted native accounting timeout')
            return original_settle(ledger,*args,**kwargs)
        def fs(*args):
            # A fixed pressure step after gate release, independent of how
            # often baseline SQL polls global safety.
            current = (3 if mode=='final-growth' else 1)*1024**3 if owner.checks else 2*1024**3
            return {'free_bytes':0 if mode=='floor' else current,'wal_bytes':0,'errors':{}}
        with operation(self.repo) as lease,ExitStack() as st:
            w._atomic(self.attempt/'launch.json',{'operation_fd':lease.fd})
            fd=os.dup(lease.fd);w._atomic(self.attempt/'launch.json',{'operation_fd':fd})
            st.enter_context(patch.object(w.time,'monotonic',lambda:original_clock()+clock_offset[0]))
            st.enter_context(patch.object(a.AllocationLedger,'settle',settle))
            st.enter_context(patch.object(w,'_atomic',atomic))
            st.enter_context(patch.object(w.signal,'signal',lambda *args:None))
            st.enter_context(patch.object(w.os,'nice',lambda *args:None))
            st.enter_context(patch.object(w,'_check_binding',lambda *args:None))
            st.enter_context(patch.object(w,'_capture_status',return_value=(None,None)))
            st.enter_context(patch.object(w,'_generation',return_value=None))
            st.enter_context(patch.object(w,'_observe_filesystem',fs))
            st.enter_context(patch.object(w,'_observe',return_value={'rss_bytes':100,'errors':{},'cpu_seconds':0,'process_identity':[child.pid,os.getpid(),123,4],'sampled_at':'20261116T000000'}))
            st.enter_context(patch.object(w.subprocess,'Popen',return_value=child))
            st.enter_context(patch.object(b,'verify_receipt',lambda *args:None))
            st.enter_context(patch.object(b,'record_success',lambda *args:None))
            st.enter_context(patch.object(b,'retire_success',lambda *args:None))
            st.enter_context(patch.object(w,'_promote',return_value=True))
            w._supervise(self.home,'first',w._lock(self.home/'worker.lock'),(fd,))
        return w._read(self.attempt/'terminal.json')
    def test_actual_outer_ignores_unrelated_volume_and_samples_final_writes(self):
        out=self.run_outer();self.assertEqual(out['state'],'complete',out)
        self.assertIn('gate',self.checks)
        self.assertGreaterEqual(out['final_owned_growth_bytes'],65536)
        self.assertIn('owned_allocation',out['observations'])
    def test_post_child_exit_true_growth_refuses(self):
        out=self.run_outer('final-growth');self.assertEqual(out['state'],'refused',out)
        self.assertIn('growth',out['failure'])
    def test_accounting_failure_settles_child_and_retains_terminal_failure(self):
        out=self.run_outer('accounting-failure')
        self.assertEqual(out['state'],'failed',out)
        self.assertEqual(out['returncode'],-9)
        self.assertIn('planted native accounting timeout',out['failure'])
        with operation(self.repo):pass
    def test_failed_diagnostic_write_cannot_leave_settled_child_active(self):
        with self.assertRaisesRegex(OSError,'planted diagnostic write failure'):
            self.run_outer('failure-report-disk')
        out=w._read(self.attempt/'terminal.json')
        self.assertEqual(out['state'],'failed',out)
        self.assertEqual(out['returncode'],-9)
        self.assertEqual(out['supervisor_failure']['type'],'TimeoutError')
        with operation(self.repo):pass
    def test_floor_blocks_before_child_gate(self):
        out=self.run_outer('floor');self.assertEqual(out['state'],'refused',out)
        self.assertNotIn('gate',self.checks)
    def test_live_native_shared_registration_is_independently_queried(self):
        with operation(self.repo) as lease:
            with a.observed_operation(self.repo,self.control,lease,execution='native',resources=JobResources(max_spool_bytes=16*1024*1024)) as ledger:
                native=self.control/'native-home';native.mkdir()
                ledger.watch(native,tree=True)
                ledger.put('native:123',json.dumps({'home':str(native),'pgid':456}))
                calls=[]
                def observe(group,home):
                    calls.append((group,home));return {'state':'observed-open-unlinked','pgid':group,'coverage':'complete','reference_coverage':'lsof-unlinked-cross-check','processes':[],'files':[],'started_monotonic':time.monotonic(),'finished_monotonic':time.monotonic()}
                ledger.native_observer=observe
                ledger.tick(force=True);self.assertEqual(calls,[(456,native)])
                ledger.native_observer=lambda *args: {'state':'unknown','pgid':456}
                with self.assertRaisesRegex(OSError,'incomplete'):ledger.tick(force=True)
                ledger.db.execute("DELETE FROM state WHERE k LIKE 'native:%'");ledger.db.commit()
    def test_stale_peer_refuses_but_bounded_startup_is_visible(self):
        with operation(self.repo) as lease:
            with a.observed_operation(self.repo,self.control,lease,execution='peer',resources=JobResources(max_spool_bytes=16*1024*1024)) as ledger:
                ledger.required_peer=(123,time.monotonic());ledger.tick(force=True)
                self.assertEqual(ledger.last['child_resource_observation'],'initializing')
                ledger.required_peer=(123,time.monotonic()-7)
                with self.assertRaisesRegex(OSError,'stale/unavailable'):ledger.tick(force=True)
                ledger.required_peer=None
    def test_retry_keeps_exact_baseline_and_positive_charge(self):
        with operation(self.repo) as lease:
            for i in range(2):
                with a.observed_operation(self.repo,self.control,lease,execution='retry',resources=JobResources(max_spool_bytes=16*1024*1024)) as ledger:
                    if not i:
                        p=self.control/'new';p.write_bytes(b'x'*65536);ledger.watch(p);ledger.tick(force=True)
                        before=ledger.last['domains']['control']['positive_growth_bytes'];baseline=ledger.baseline
                    else:
                        self.assertEqual(ledger.baseline,baseline)
                        self.assertGreaterEqual(ledger.last['domains']['control']['positive_growth_bytes'],before)

    def test_startup_control_growth_blocks_before_gate(self):
        # A sparse file supplies real logical allocation without a large fixture.
        with (self.home/'prestart-output').open('wb') as stream:
            stream.truncate(33*1024*1024)
        out=self.run_outer();self.assertEqual(out['state'],'refused',out)
        self.assertNotIn('gate',self.checks)
        self.assertIn('growth',out['failure'])
    def test_owned_policy_preserves_independent_floor_wal_and_rss(self):
        with operation(self.repo) as lease:
            with a.observed_operation(self.repo,self.control,lease,execution='guards',resources=JobResources(max_spool_bytes=16*1024*1024)) as ledger:
                limits=w.WorkerLimits(wall_seconds=30,max_rss_bytes=1024,max_volume_growth_bytes=32*1024*1024)
                capture=CaptureLimits(min_free_bytes=10,max_wal_bytes=100)
                good={'free_bytes':1000,'wal_bytes':0,'rss_bytes':100,'owned_allocation':ledger.last}
                binding=(ledger.execution,ledger.baseline)
                self.assertIsNone(w._refusal(good,None,limits,capture,allocation_binding=binding))
                for field,value,reason in [('free_bytes',9,'free disk'),('wal_bytes',101,'WAL'),('rss_bytes',1025,'RSS'),('owned_allocation',None,'unavailable')]:
                    with self.subTest(field=field):
                        self.assertIn(reason,w._refusal(dict(good,**{field:value}),None,limits,capture,allocation_binding=binding))

    def test_deadline_refusal_persists_terminal_and_releases_leases(self):
        out=self.run_outer('deadline')
        self.assertEqual(out['state'],'refused',out)
        self.assertRegex(out['failure'],'deadline|wall-time')
        with operation(self.repo):pass
