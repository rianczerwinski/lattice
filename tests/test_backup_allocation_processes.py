"""Fresh Python processes only; recorded native seams, no Restic invocation."""
from pathlib import Path
from dataclasses import asdict
from types import SimpleNamespace
from unittest.mock import patch
import json,os,subprocess,sys,tempfile,time,unittest
from lattice import backup_allocation as allocation, backup_integrity as integrity, backup_repository as capture, snapshot_repository as native
from lattice.repository_operation import operation
from lattice.snapshot_index import JobResources
from lattice.snapshot_capture import CaptureLimits

BOOT = "import sys,os,types,importlib.util; p=types.ModuleType('lattice'); p.__path__=sys.argv[1].split('|'); sys.modules['lattice']=p; spec=importlib.util.spec_from_file_location('lattice.backup_integrity',os.environ.get('LATTICE_TEST_INTEGRITY_SOURCE',p.__path__[0]+'/backup_integrity.py')); m=importlib.util.module_from_spec(spec); sys.modules[spec.name]=m; spec.loader.exec_module(m); __file__=sys.argv[2]; exec(compile(open(sys.argv[2]).read(),sys.argv[2],'exec'))"
def child_argv(mode, root, *args):
    import lattice
    return [sys.executable,'-I','-B','-c',BOOT,'|'.join(lattice.__path__),str(Path(__file__).resolve()),mode,str(root),*map(str,args)]

def integrity_phase(root,phase):
    config=json.loads((root/'config.json').read_text())
    repo=Path(config['backend']['repository']);control=Path(config['backend']['control']);kit=Path(config['backend']['kit'])
    rid='a'*64
    class Process:
        pid=32123;returncode=0
        def __init__(self,argv,**kw):
            assert argv[argv.index('--no-cache')+1:]==['cat','config']
            assert allocation.current().baseline
            kw['stdout'].write(json.dumps({'id':rid}).encode());kw['stdout'].flush()
        def wait(self,timeout=None):return 0
        def poll(self):return 0
    class Scrubber:
        def __init__(self,store):self.store=store
        def step(self,**kw):
            ledger=allocation.current();p=control/'failed-unit-evidence'
            ledger.watch(p);p.write_bytes(b'failed-and-retained'*4096);ledger.tick(force=True)
            if phase=='fail':raise OSError('planted integrity failure')
            return {'completed_batches_this_step':1,'population_bytes':1,'enrollment_complete':True}
    with patch.object(native.subprocess,'Popen',Process),patch.object(native.os,'getpgid',return_value=456),patch.object(allocation,'native_unlinked',lambda group,home,*,retain=None:{'state':'observed-open-unlinked','pgid':group,'coverage':'complete','reference_coverage':'lsof-unlinked-cross-check','processes':[],'files':[],'started_monotonic':time.monotonic(),'finished_monotonic':time.monotonic()}),patch.object(integrity,'Scrubber',Scrubber),patch.object(integrity,'scrub_state',return_value={'intents':{},'pending':{}}):
        try: result=integrity.run(config)
        except OSError as error:
            if phase!='fail' or str(error)!='planted integrity failure':raise
            result=integrity.status(config)
    invocation=result['invocation'];home=control/('allocation-'+invocation)
    with operation(repo) as lease:
        ledger=allocation.AllocationLedger(home,roots={repo:'native-repository',control:'control'},excluded=(home,),execution=invocation,lease=lease,repository=repo)
        report={'state':result['state'],'invocation':invocation,'baseline':ledger.baseline,'control_growth':ledger.db.execute("SELECT growth FROM totals WHERE domain='control'").fetchone()[0]}
        ledger.close()
    (root/(phase+'-report.json')).write_text(json.dumps(report))

def shared_phase(root,fd):
    repo=root/'repo';control=root/'control';job=root/'job'
    from lattice.repository_operation import OperationLease
    lease=OperationLease.inherited(repo,int(fd))
    with allocation.observed_operation(repo,control,lease,execution='shared',resources=JobResources(max_spool_bytes=16*1024*1024),outputs=(job,)) as ledger:
        p=control/'child-owned';ledger.watch(p);p.write_bytes(b'x'*65536)
        ledger.tick(force=True)
        native_home=control/'recorded-native';ledger.watch(native_home,tree=True);native_home.mkdir()
        ledger.put('native:32123',json.dumps({'home':str(native_home),'pgid':456}))
        ledger.native_observer=lambda group,home:{'state':'observed-open-unlinked','pgid':group,'coverage':'complete','reference_coverage':'lsof-unlinked-cross-check','processes':[],'files':[],'started_monotonic':time.monotonic(),'finished_monotonic':time.monotonic()}
        (job/'child-ready').write_text(ledger.baseline)
        # Real process contention and ongoing native-style writer boundaries.
        until=time.monotonic()+.4
        while time.monotonic()<until:
            ledger.tick(force=True);time.sleep(.02)
        ledger.db.execute("DELETE FROM state WHERE k='native:32123'");ledger.db.commit()

def anonymous_phase(root,phase):
    sys.path.insert(0,str(Path(__file__).parent))
    from test_backup_allocation_repairs import spill_descriptors
    repo=root/'repo';control=root/'control'
    resources=JobResources(max_spool_bytes=16*1024*1024)
    with operation(repo) as lease:
        with allocation.observed_operation(repo,control,lease,execution='anonymous',resources=resources) as ledger:
            ledger.last_tick=time.monotonic()+60
            with (root/phase).open('rb') as stream,spill_descriptors(stream):resources.sample()
            ledger.tick(force=True)
            report={'baseline':ledger.baseline,'growth':ledger.last['domains']['metadata']['positive_growth_bytes']}
            (root/(phase+'-report.json')).write_text(json.dumps(report))

class Processes(unittest.TestCase):
    def setUp(self):
        self.root=Path(tempfile.mkdtemp(prefix='process-allocation-',dir=os.environ.get('LATTICE_TEST_EVIDENCE'))).resolve()
        for name in ('repo','control','kit','job'):(self.root/name).mkdir()
    def test_fresh_integrity_failure_retry_preserves_invocation_baseline_and_cause(self):
        root=self.root;kit=root/'kit';(kit/'restic').write_bytes(b'recorded native');(kit/'password').write_bytes(b'fixture-only')
        native.atomic(kit/'recovery.json',{'repository_id':'a'*64,'binary_sha256':native.identity(kit/'restic')[0]})
        config={'backend':{'kind':capture.KIND,'repository':str(root/'repo'),'control':str(root/'control'),'kit':str(kit),'limits':asdict(native.RepositoryLimits(min_free_bytes=1,catalog_bytes=16*1024*1024))},'source':str(root/'unused-source'),'capture_limits':asdict(CaptureLimits(min_free_bytes=1)),'volume_reservation_required':False,'integrity':{'max_bytes':1024*1024,'max_seconds':30,'max_enroll_batches':1,'catalog_bytes':16*1024*1024,'metadata_records':100,'reservation_bytes':32*1024*1024}}
        (root/'config.json').write_text(json.dumps(config))
        failed_record = None
        for phase in ('fail','retry'):
            completed=subprocess.run(child_argv('integrity-'+phase,root),capture_output=True,timeout=30)
            (root/(phase+'-stdout')).write_bytes(completed.stdout);(root/(phase+'-stderr')).write_bytes(completed.stderr)
            self.assertEqual(completed.returncode,0,completed.stderr.decode())
            if phase=='fail':
                prior=(root/'control/scheduled-integrity.json').read_bytes()
                failed_record=(root/'failure-status-retained.json',prior)
                failed_record[0].write_bytes(prior)
                self.assertEqual(json.loads(prior)['error']['message'],'planted integrity failure')
        first=json.loads((root/'fail-report.json').read_text());second=json.loads((root/'retry-report.json').read_text())
        self.assertEqual(first['state'],'failed');self.assertEqual(second['state'],'complete')
        self.assertEqual(first['invocation'],second['invocation']);self.assertEqual(first['baseline'],second['baseline'])
        self.assertGreaterEqual(second['control_growth'],first['control_growth'])
        self.assertTrue((root/'control/failed-unit-evidence').is_file())
        self.assertEqual(failed_record[0].read_bytes(),failed_record[1])
    def test_parent_and_fresh_child_share_serialized_ledger_and_native_registry(self):
        repo=self.root/'repo';control=self.root/'control';job=self.root/'job'
        with operation(repo) as lease:
            with allocation.observed_operation(repo,control,lease,execution='shared',resources=JobResources(max_spool_bytes=16*1024*1024),outputs=(job,)) as ledger:
                calls=[]
                def observe(group,home):calls.append(group);return {'state':'observed-open-unlinked','pgid':group,'coverage':'complete','reference_coverage':'lsof-unlinked-cross-check','processes':[],'files':[],'started_monotonic':time.monotonic(),'finished_monotonic':time.monotonic()}
                ledger.native_observer=observe
                with (job/'python-out').open('wb') as out,(job/'python-err').open('wb') as err:
                    child=subprocess.Popen(child_argv('shared',self.root,lease.fd),pass_fds=(lease.fd,),stdout=out,stderr=err)
                    until=time.monotonic()+10
                    while child.poll() is None and time.monotonic()<until:
                        ledger.tick(force=True);time.sleep(.02)
                    self.assertEqual(child.wait(timeout=2),0,(job/'python-err').read_text())
                self.assertEqual((job/'child-ready').read_text(),ledger.baseline)
                self.assertTrue(calls);self.assertEqual(set(calls),{456})
                ledger.tick(force=True)
                self.assertGreaterEqual(ledger.last['domains']['control']['positive_growth_bytes'],65536)

    def test_fresh_process_distinct_anonymous_spills_keep_all_prior_charge(self):
        for name,size in [('first-spill',65536),('second-spill',98304)]:
            (self.root/name).write_bytes(b'x'*size)
            completed=subprocess.run(child_argv('anonymous',self.root,name),capture_output=True,timeout=30)
            (self.root/(name+'-stdout')).write_bytes(completed.stdout)
            (self.root/(name+'-stderr')).write_bytes(completed.stderr)
            self.assertEqual(completed.returncode,0,completed.stderr.decode())
        first=json.loads((self.root/'first-spill-report.json').read_text())
        second=json.loads((self.root/'second-spill-report.json').read_text())
        self.assertEqual(first['baseline'],second['baseline'])
        self.assertGreaterEqual(first['growth'],65536)
        self.assertGreaterEqual(second['growth'],65536+98304)

if __name__=='__main__':
    if sys.argv[3].startswith('integrity-'):integrity_phase(Path(sys.argv[4]),sys.argv[3][10:])
    elif sys.argv[3]=='anonymous':anonymous_phase(Path(sys.argv[4]),sys.argv[5])
    elif sys.argv[3]=='shared':shared_phase(Path(sys.argv[4]),sys.argv[5])
