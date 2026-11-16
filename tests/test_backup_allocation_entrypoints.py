"""Ordinary entrypoints with strict recorded native seams; no native execution."""
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest
from contextlib import ExitStack
from dataclasses import asdict
from types import SimpleNamespace
from unittest.mock import patch

from lattice import backup_allocation as allocation
from lattice import backup_repository as capture
from lattice import backup_integrity as integrity
from lattice import snapshot_repository as native
from lattice.repository_operation import operation
from lattice.snapshot_index import JobResources
from lattice.snapshot_capture import CaptureLimits


class OrdinaryEntrypoints(unittest.TestCase):
    def setUp(self):
        self.root=Path(tempfile.mkdtemp(prefix='ordinary-allocation-',dir=os.environ.get('LATTICE_TEST_EVIDENCE'))).resolve()
        self.repo=self.root/'repo';self.control=self.root/'control';self.kit=self.root/'kit';self.attempt=self.root/'job'/'attempts'/'first'
        for p in (self.repo,self.control,self.kit,self.attempt): p.mkdir(parents=True)
        (self.repo/'retained').write_bytes(b'x'*8192)
        (self.kit/'restic').write_bytes(b'recorded native seam')
        (self.kit/'password').write_bytes(b'private fixture only')
        self.id='a'*64
        native.atomic(self.kit/'recovery.json',{'repository_id':self.id,'binary_sha256':native.identity(self.kit/'restic')[0]})
        self.limits=asdict(native.RepositoryLimits(min_free_bytes=1,catalog_bytes=16*1024*1024))
        self.backend={'kind':capture.KIND,'repository':str(self.repo),'kit':str(self.kit),'control':str(self.control),'limits':self.limits}
        self.calls=[];self.groups=[]
        self.stack=ExitStack()
        owner=self
        class Process:
            pid=32123
            returncode=0
            def __init__(self,argv,**kw):
                ledger=allocation.current()
                owner.assertIsNotNone(ledger,'ordinary native dispatch escaped allocation context')
                owner.assertIsNotNone(ledger.baseline)
                owner.assertEqual(ledger.lease.validate(owner.repo),ledger.lease.fd)
                owner.assertIn(ledger.home/'ledger.sqlite3',ledger.resources.paths)
                owner.assertEqual(kw['env']['TMPDIR'],str(Path(kw['stdout'].name).parent))
                owner.assertIn('--no-cache',argv)
                command=argv[argv.index('--no-cache')+1:]
                owner.assertIn(command,(['cat','config'],['snapshots','--json','--tag','fixture']))
                owner.calls.append(command)
                kw['stdout'].write(json.dumps({'id':owner.id} if command==['cat','config'] else []).encode());kw['stdout'].flush()
            def wait(self,timeout=None): return 0
            def poll(self): return 0
        self.stack.enter_context(patch.object(native.subprocess,'Popen',Process))
        self.stack.enter_context(patch.object(native.os,'getpgid',return_value=45678))
        def descriptors(pgid,home,*,retain=None):
            owner.assertTrue(callable(retain),'native observation must retain validated partial measurements')
            owner.groups.append(pgid)
            return {'state':'observed-open-unlinked','pgid':pgid,'coverage':'complete','reference_coverage':'lsof-unlinked-cross-check','processes':[],'files':[],'started_monotonic':time.monotonic(),'finished_monotonic':time.monotonic()}
        self.original_unlinked=allocation.native_unlinked
        self.stack.enter_context(patch.object(allocation,'native_unlinked',descriptors))
    def tearDown(self): self.stack.close()
    def request(self):
        backend=dict(self.backend,repository_id=self.id,baseline=None)
        return {'backend':backend,'job_id':'b'*32,'capture_limits':asdict(CaptureLimits(min_free_bytes=1,max_spool_bytes=16*1024*1024)),
            'limits':{'max_volume_growth_bytes':64*1024*1024}}
    def fake_capture(self,request,attempt,repo,store,lease):
        ledger=allocation.current();self.assertIsNotNone(ledger)
        # An actual nested JobResources context must not drop the outer ledger.
        with JobResources(max_spool_bytes=16*1024*1024).activate() as child:
            path=self.control/'nested.sqlite3'
            with child.file(path):
                path.write_bytes(b'z'*32768);child.sample();ledger.tick(force=True)
            self.assertGreaterEqual(ledger.last['domains']['control']['positive_growth_bytes'],32768)
        repo.run(['snapshots','--json','--tag','fixture'])
        path=self.control/('online-'+request['job_id'])/('.lattice-online-'+'c'*32)
        path.parent.mkdir(exist_ok=True);repo.payload_scratch.claim(path,'capture');path.mkdir();repo.payload_scratch.created(path)
        (path/'proof').write_bytes(b'ok')
        return {'captured':True}
    def test_capture_entire_native_boundary(self):
        request=self.request()
        with operation(self.repo) as lease:
            native.atomic(self.attempt/'launch.json',{'operation_fd':lease.fd})
            with patch.object(capture,'_capture_owned',self.fake_capture),patch.object(capture,'generation',return_value=self.control/('online-'+request['job_id'])/('.lattice-online-'+'c'*32)):
                result=capture.capture(request,self.attempt,inherited_fds=(lease.fd,))
        self.assertTrue(result['captured'])
        self.assertIn('fresh owned',result['native_phase_pressure']['basis'])
        self.assertEqual(self.calls,[['cat','config'],['snapshots','--json','--tag','fixture']])
        self.assertTrue(self.groups);self.assertEqual(set(self.groups),{45678})
        self.assertIsNone(allocation.current())
    def test_integrity_entire_native_boundary(self):
        owner=self
        class Scrubber:
            def __init__(self,store): self.store=store
            def step(self,**kw):
                self.store.repo.run(['snapshots','--json','--tag','fixture'])
                return {'completed_batches_this_step':1,'population_bytes':1,'enrollment_complete':True}
        config={'backend':self.backend,'source':str(self.root/'source'),'capture_limits':asdict(CaptureLimits(min_free_bytes=1)),
            'volume_reservation_required':False,'integrity':{'max_bytes':1024*1024,'max_seconds':30,'max_enroll_batches':1,'catalog_bytes':16*1024*1024,'metadata_records':100,'reservation_bytes':32*1024*1024}}
        with patch.object(integrity,'Scrubber',Scrubber),patch.object(integrity,'scrub_state',return_value={'intents':{},'pending':{}}):
            result=integrity.run(config)
        self.assertEqual(result['state'],'complete');self.assertIsNotNone(result['phase_pressure']['owned_growth_bytes'])
        self.assertTrue(self.groups);self.assertEqual(set(self.groups),{45678})
        self.assertIsNone(allocation.current())
    def test_descriptor_failure_prevents_capture_success(self):
        request=self.request()
        with operation(self.repo) as lease:
            native.atomic(self.attempt/'launch.json',{'operation_fd':lease.fd})
            with patch.object(allocation,'native_unlinked',side_effect=OSError('descriptor unavailable')):
                with self.assertRaises(BaseExceptionGroup) as caught:
                    capture.capture(request,self.attempt,inherited_fds=(lease.fd,))
                self.assertTrue(caught.exception.exceptions)
                for error in caught.exception.exceptions:
                    self.assertIsInstance(error,OSError)
                    self.assertIn('descriptor unavailable',str(error))
        self.assertFalse((self.control/'selected.json').exists())
    def test_owned_in_place_writer_and_retry(self):
        with operation(self.repo) as lease:
            job=JobResources(max_spool_bytes=16*1024*1024)
            with allocation.observed_operation(self.repo,self.control,lease,execution='retry',resources=job) as ledger:
                p=self.control/'active';p.write_bytes(b'a');ledger.watch(p)
                with p.open('ab') as out:out.write(b'z'*65536)
                ledger.tick(force=True);before=ledger.last['domains']['control']['positive_growth_bytes'];baseline=ledger.baseline
            with allocation.observed_operation(self.repo,self.control,lease,execution='retry',resources=job) as ledger:
                self.assertEqual(ledger.baseline,baseline)
                self.assertGreaterEqual(ledger.last['domains']['control']['positive_growth_bytes'],before)
    def test_baseline_fence_rejects_changed_prior_directory(self):
        with operation(self.repo) as lease:
            ledger=allocation.AllocationLedger(self.control/'ledger',roots={self.repo:'native-repository'},execution='fence',lease=lease,repository=self.repo,max_entries=100)
            try:
                row=ledger.db.execute('SELECT path,domain,dev,ino,mtime,ctime,offset,skipped FROM dirs LIMIT 1').fetchone()
                ledger._page(row,baseline=True,deadline=time.monotonic()+2);ledger.db.commit()
                (self.repo/'late').write_bytes(b'z')
                with self.assertRaisesRegex(OSError,'fence changed'):
                    while not ledger.inventory_step():pass
            finally:ledger.close()

    def test_volatile_control_prewrite_baseline_has_no_retained_credit(self):
        output=self.root/'live-control';output.mkdir();(output/'existing').write_bytes(b'z'*32768)
        with operation(self.repo) as lease:
            with allocation.observed_operation(self.repo,self.control,lease,execution='volatile',
                    resources=JobResources(max_spool_bytes=16*1024*1024),outputs=(output,)) as ledger:
                self.assertGreaterEqual(ledger.last['domains']['control']['positive_growth_bytes'],32768)
    def test_global_floor_refuses_before_native_dispatch(self):
        with operation(self.repo) as lease:
            with patch.object(allocation.shutil,'disk_usage',return_value=SimpleNamespace(free=0)):
                with self.assertRaisesRegex(OSError,'reserve breached'):
                    with allocation.observed_operation(self.repo,self.control,lease,execution='floor',
                            resources=JobResources(max_spool_bytes=16*1024*1024),min_free_bytes=10):pass
        self.assertEqual(self.calls,[])
    def test_descriptor_observation_failure_keeps_error_evidence(self):
        from lattice import backup_observation
        with patch.object(backup_observation,'observe_group_descriptors',side_effect=OSError('planted descriptor denial')), patch.object(allocation.subprocess,'run',return_value=SimpleNamespace(returncode=1)):
            with self.assertRaisesRegex(OSError,'descriptor observation'):
                self.original_unlinked(45678,self.attempt)
        self.assertIn('descriptor', (self.attempt/'allocation-lsof.err').read_text())

if __name__=='__main__':unittest.main(verbosity=2)
