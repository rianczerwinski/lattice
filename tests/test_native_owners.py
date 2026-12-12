"""Native-owner reconciliation using real ledgers, leases and bounded Python children.

External descriptor acquisition and the supervisor payload are labelled doubles.
Native process-group absence, repository exclusion and ledgers remain real;
running-OS descriptor measurement is a separate qualification obligation.
No Restic, provider, service or capture job runs; files belong to pytest tmp_path.
"""
from contextlib import contextmanager
from dataclasses import asdict
import io
import json
import os
from pathlib import Path
import select
import sqlite3
import subprocess
import sys
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import pytest

from lattice import backup_allocation as allocation
from lattice import backup_observation as observation
from lattice import backup_worker as worker
from lattice.repository_operation import OperationLease, operation
from lattice.snapshot_index import JobResources, SnapshotResourceRefusal
from lattice.backup_attribution import owned_growth


class TestNativeOwners(unittest.TestCase):
    @pytest.fixture(autouse=True)
    def setup_paths(self, tmp_path: Path):
        self.root = tmp_path
        self.repo = self.root/'repository'; self.control = self.root/'control'
        self.repo.mkdir(); self.control.mkdir()
        self.retained = self.repo/'retained'
        self.retained.write_bytes(b'retained payload' * 1024)
        # A genuinely exited selected group, not a guessed absent PID.
        child = subprocess.Popen([sys.executable, '-B', '-c', 'pass'], start_new_session=True)
        self.pid = child.pid
        self.assertEqual(child.wait(timeout=3), 0)
        self.execution = 'capture-private'; self.native_home = self.control/'native-predecessor'
        self.descriptor_calls = []
        self.raw_output = b''; self.error_output = b''; self.query_failure = None

    def descriptor_query(self, argv, *, stdout, stderr, **kwargs):
        self.assertEqual(argv[:4], ['/usr/sbin/lsof', '-nP', '-a', '-g'])
        self.descriptor_calls.append(argv)
        if self.query_failure:
            raise self.query_failure
        stdout.write(self.raw_output); stderr.write(self.error_output)
        return SimpleNamespace(returncode=0 if self.raw_output else 1)

    def resources(self):
        return JobResources(directory=self.control, max_spool_bytes=16*1024**2,
            deadline=time.monotonic()+20)

    @contextmanager
    def surviving_native_group(self):
        # Reap the selected leader while one owned descendant keeps its group
        # alive. The test runner's group may contain unrelated open-unlinked
        # telemetry, so an empty lsof double cannot truthfully describe it.
        child = subprocess.Popen([sys.executable, '-B', '-c',
            'import os,sys; pid=os.fork(); '
            'os._exit(0) if pid else None; '
            'print(os.getpid(),os.getpgrp(),flush=True); sys.stdin.buffer.read(1)'],
            start_new_session=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        original_pid = self.pid
        try:
            ready, _, _ = select.select([child.stdout], [], [], 3)
            self.assertTrue(ready, 'owned descendant did not acknowledge startup')
            descendant, group = map(int, child.stdout.readline().split())
            self.assertEqual(group, child.pid)
            self.assertEqual(os.getpgid(descendant), child.pid)
            self.assertEqual(child.wait(timeout=3), 0)
            self.pid = child.pid
            yield group
        finally:
            self.pid = original_pid
            child.stdin.close()  # EOF also terminates the child after parent loss.
            ready, _, _ = select.select([child.stdout], [], [], 3)
            self.assertTrue(ready, 'owned descendant did not release its output')
            self.assertEqual(child.stdout.read(), b'')
            child.stdout.close()
            self.assertEqual(child.wait(timeout=3), 0)

    @contextmanager
    def observed(self, lease, **kwargs):
        # Both descriptor acquisitions agree on the deliberately empty census.
        # Otherwise pytest's inherited unlinked capture files contradict fake
        # lsof output before the real process-group/ownership guard is reached.
        # Parsing, cross-checks, resource accounting and killpg(..., 0) are real.
        def empty_descriptors(pgid, **_):
            now = time.monotonic()
            return dict(state='observed-open-unlinked', pgid=pgid,
                coverage='numeric-fds-and-selected-mappings', files=[], processes=[],
                holders=[], mapped_holders=[], mapping_measurements=[],
                started_monotonic=now, finished_monotonic=now)
        with patch.object(allocation.subprocess, 'run', self.descriptor_query), \
                patch.object(observation, 'observe_group_descriptors', empty_descriptors):
            with allocation.observed_operation(self.repo,self.control,lease,
                    execution=self.execution,resources=self.resources(),
                    min_free_bytes=1,growth_bytes=16*1024**2,**kwargs) as ledger:
                yield ledger

    def seed_interrupted(self, *, legacy=True, group=None, outputs=()):
        with operation(self.repo) as lease, self.observed(lease,outputs=outputs) as ledger:
            ledger.watch(self.native_home,tree=True)
            self.native_home.mkdir()
            ledger.native_started(self.pid,self.native_home,pgid=self.pid if group is None else group)
            payload=self.native_home/'retained-output'
            payload.write_bytes(b'owned predecessor output'*500)
            ledger.tick(force=True)
            self.amount=allocation.allocation(payload.stat())
            self.baseline=ledger.baseline
            self.before_totals=ledger.db.execute('SELECT * FROM totals ORDER BY domain').fetchall()
            if legacy:
                ledger.put('native:'+str(self.pid),json.dumps({
                    'home':str(self.native_home),'pgid':self.pid if group is None else group}))
                ledger.db.commit()
            # Lost native_finished is the planted interruption. Observe and
            # close normally without pretending the persistent owner vanished.
        self.assertEqual(len(self.native_rows()),1)

    @property
    def database(self):
        return self.control/('allocation-'+self.execution)/'ledger.sqlite3'

    def native_rows(self):
        with sqlite3.connect(self.database.as_uri()+'?mode=ro',uri=True) as db:
            rows=db.execute("SELECT k,v FROM state WHERE k LIKE 'native:%' ORDER BY k").fetchall()
        db.close()
        return rows

    def snapshot(self, lease):
        return allocation.native_takeover_snapshot(self.repo,self.control,lease,
            execution=self.execution,attempt_id='successor-attempt')

    def test_fresh_takeover_settles_legacy_without_losing_charge(self):
        self.seed_interrupted()
        with operation(self.repo) as lease:
            snapshot=self.snapshot(lease)
            (self.root/'takeover.json').write_text(json.dumps(snapshot,indent=2)+'\n')
            with self.observed(lease,native_takeover=snapshot,attempt_id='successor-attempt') as ledger:
                self.assertEqual(ledger.baseline,self.baseline)
                # Same condition as the worker's final promotion guard.
                self.assertEqual(ledger.last['native_descriptors'],[],
                    'successful capture still has registered native owners')
                self.assertEqual(self.native_rows(),[])
                audit=json.loads(ledger.get('native-reconciled:'+snapshot['acquisition']))
                self.assertEqual(audit['registrations'],[list(row) for row in snapshot['registrations']])
                self.assertEqual(len(audit['observation']['native_descriptors']),1)
                self.assertGreaterEqual(owned_growth(ledger.last,execution=self.execution,
                    baseline=self.baseline,now=time.monotonic(),freshness_seconds=6),self.amount)
                for before,after in zip(self.before_totals,ledger.db.execute('SELECT * FROM totals ORDER BY domain')):
                    self.assertEqual(before[:2],after[:2]); self.assertGreaterEqual(after[2],before[2])
                self.assertEqual(self.retained.read_bytes(),b'retained payload'*1024)
                self.assertTrue((self.native_home/'retained-output').exists())
                (self.root/'settled.json').write_text(json.dumps({'last':ledger.last,'audit':audit},indent=2)+'\n')

    def test_inherited_description_cannot_attest_takeover(self):
        self.seed_interrupted()
        with operation(self.repo) as lease:
            inherited=OperationLease.inherited(self.repo,lease.fd)
            with self.assertRaisesRegex(OSError,'newly acquired'):
                self.snapshot(inherited)
            self.snapshot(lease)
            with self.assertRaisesRegex(OSError,'newly acquired'):
                self.snapshot(lease)
        self.assertEqual(len(self.native_rows()),1)

    def test_descriptor_holder_outside_original_group_blocks_takeover(self):
        self.seed_interrupted()
        with operation(self.repo) as lease:
            holder=subprocess.Popen([sys.executable,'-B','-c',
                'import sys; print("held",flush=True); sys.stdin.buffer.read(1)'],
                pass_fds=(lease.fd,),start_new_session=True,stdin=subprocess.PIPE,stdout=subprocess.PIPE)
            self.assertEqual(holder.stdout.readline(),b'held\n')
        try:
            with self.assertRaises(BlockingIOError):
                with operation(self.repo):
                    self.fail('fresh EX must not bypass descendant ownership')
        finally:
            holder.stdin.close(); self.assertEqual(holder.wait(timeout=3),0); holder.stdout.close()
        with operation(self.repo) as lease:
            self.assertIsNotNone(lease.takeover)
        self.assertEqual(len(self.native_rows()),1)

    def test_live_group_refuses_despite_empty_descriptor_query(self):
        with self.surviving_native_group() as group:
            self.seed_interrupted(group=group)
            with operation(self.repo) as lease:
                snapshot=self.snapshot(lease)
                with self.assertRaisesRegex(OSError,'still alive'):
                    with self.observed(lease,native_takeover=snapshot,attempt_id='successor-attempt'):
                        self.fail('live native owner admitted')
            self.assertEqual(len(self.native_rows()),1)

    def test_foreign_execution_attempt_baseline_and_changed_rows_refuse(self):
        self.seed_interrupted(legacy=False)
        for fault in ('execution','attempt_id','baseline','repository_identity','changed-row'):
            with self.subTest(fault=fault), operation(self.repo) as lease:
                snapshot=self.snapshot(lease)
                if fault == 'changed-row':
                    snapshot['registrations'][0]=(snapshot['registrations'][0][0], '{}')
                else:
                    snapshot[fault]='foreign'
                with self.assertRaisesRegex(OSError,'identity mismatch|scope changed'):
                    with self.observed(lease,native_takeover=snapshot,attempt_id='successor-attempt'):
                        self.fail('wrong ownership scope admitted')
                self.assertEqual(len(self.native_rows()),1)

    def test_registration_metadata_cannot_relabel_current_or_foreign_owners(self):
        self.seed_interrupted(legacy=False)
        key,original=self.native_rows()[0]
        for field,value in (('execution','foreign'),('baseline','foreign'),('attempt_id','successor-attempt')):
            with self.subTest(field=field), operation(self.repo) as lease:
                raw=json.dumps(dict(json.loads(original),**{field:value}))
                with sqlite3.connect(self.database) as db:
                    db.execute('UPDATE state SET v=? WHERE k=?',(raw,key))
                db.close()
                snapshot=self.snapshot(lease)
                with self.assertRaisesRegex(OSError,'another execution|current attempt'):
                    with self.observed(lease,native_takeover=snapshot,attempt_id='successor-attempt'):
                        self.fail('registration metadata silently reattributed')
                self.assertEqual(self.native_rows(),[(key,raw)])

    def test_unknown_new_registration_is_never_blindly_cleared(self):
        self.seed_interrupted()
        with operation(self.repo) as lease:
            snapshot=self.snapshot(lease)
            snapshot['registrations']=[]
            with self.assertRaisesRegex(OSError,'scope changed'):
                with self.observed(lease,native_takeover=snapshot,attempt_id='successor-attempt'):
                    self.fail('unfenced row cleared')
        self.assertEqual(len(self.native_rows()),1)

    def test_open_unlinked_and_unavailable_descriptor_observations_retain_owner(self):
        self.seed_interrupted()
        for fault in ('unlinked','stderr','unavailable'):
            with self.subTest(fault=fault), operation(self.repo) as lease:
                snapshot=self.snapshot(lease)
                self.raw_output=b'p123\nf9\ntREG\ns1024\nk0\n' if fault == 'unlinked' else b''
                self.error_output=b'planted partial query' if fault == 'stderr' else b''
                self.query_failure=OSError('planted descriptor failure') if fault == 'unavailable' else None
                # The unlinked reference deliberately lacks device/inode
                # identity; current parsing refuses before native measurement.
                refusal = {'unlinked': 'native reference field unavailable/duplicate',
                    'stderr': 'native reference census unavailable',
                    'unavailable': 'planted descriptor failure'}[fault]
                with self.assertRaisesRegex(OSError,refusal):
                    with self.observed(lease,native_takeover=snapshot,attempt_id='successor-attempt'):
                        self.fail('unknown/open-unlinked owner retired')
                self.assertEqual(len(self.native_rows()),1)
        self.assertTrue(self.descriptor_calls)

    def test_settlement_resource_failure_and_staleness_retain_owner(self):
        self.seed_interrupted()
        original_settle=allocation.AllocationLedger.settle
        for fault in ('resource','stale'):
            with self.subTest(fault=fault), operation(self.repo) as lease:
                snapshot=self.snapshot(lease)
                clock=time.monotonic; advanced=[False]
                def settle(ledger,path):
                    original_settle(ledger,path)
                    advanced[0]=True
                def check():
                    if advanced[0] and fault == 'resource':
                        raise SnapshotResourceRefusal('planted mandatory resource failure')
                with patch.object(allocation.AllocationLedger,'settle',settle), patch.object(allocation.time,'monotonic',lambda: clock()+(7 if advanced[0] and fault=='stale' else 0)):
                    with self.assertRaisesRegex(SnapshotResourceRefusal,'resource failure|stale'):
                        with self.observed(lease,native_takeover=snapshot,attempt_id='successor-attempt',check=check):
                            self.fail('unavailable/stale accounting retired owner')
                self.assertEqual(len(self.native_rows()),1)

    def test_normal_completion_retains_row_until_settlement_succeeds(self):
        with operation(self.repo) as lease, self.observed(lease) as ledger:
            ledger.watch(self.native_home,tree=True); self.native_home.mkdir()
            ledger.native_started(self.pid,self.native_home,pgid=self.pid)
            with patch.object(ledger,'settle',side_effect=SnapshotResourceRefusal('planted settlement failure')):
                with self.assertRaisesRegex(SnapshotResourceRefusal,'settlement failure'):
                    ledger.native_finished(self.pid,self.native_home)
            self.assertEqual(len(self.native_rows()),1)
            ledger.native_finished(self.pid,self.native_home)
            self.assertEqual(self.native_rows(),[])

    def test_normal_completion_rejects_duplicate_and_foreign_registration(self):
        with operation(self.repo) as lease, self.observed(lease) as ledger:
            ledger.watch(self.native_home,tree=True); self.native_home.mkdir()
            ledger.native_started(self.pid,self.native_home,pgid=self.pid)
            with self.assertRaisesRegex(OSError,'already registered'):
                ledger.native_started(self.pid,self.native_home,pgid=self.pid)
            with self.assertRaisesRegex(OSError,'identity mismatch'):
                ledger.native_finished(self.pid,self.control/'different')
            self.assertEqual(len(self.native_rows()),1)

    def test_normal_completion_cannot_discard_surviving_descendant_group(self):
        with self.surviving_native_group() as group, operation(self.repo) as lease, self.observed(lease) as ledger:
            ledger.watch(self.native_home,tree=True); self.native_home.mkdir()
            ledger.native_started(self.pid,self.native_home,pgid=group)
            with self.assertRaisesRegex(OSError,'still alive'):
                ledger.native_finished(self.pid,self.native_home)
            self.assertEqual(len(self.native_rows()),1)

    def test_launcher_persists_exact_takeover_before_dispatch(self):
        self.seed_interrupted()
        root=self.root/'jobs';controller=worker.BackupWorker(root)
        home=root/('a'*32);home.mkdir();(home/'attempts').mkdir()
        request={'job_id':'a'*32,'backend':{'repository':str(self.repo),'control':str(self.control)},'environment':{}}
        # Use the same execution as the seeded ledger; home naming is outside
        # this private launch seam (no submit, capture or supervisor dispatch).
        request['job_id']='private'
        worker._atomic(home/'request.json',request)
        dispatched=[]
        def popen(argv,**kwargs):
            attempt=home/'attempts'/argv[5]
            launch=worker._read(attempt/'launch.json')
            self.assertEqual(launch['native_takeover']['registrations'],[list(row) for row in self.native_rows()])
            self.assertEqual(launch['native_takeover']['attempt_id'],launch['attempt_id'])
            dispatched.append(launch)
            return SimpleNamespace(wait=lambda:0)
        lease_fd=worker._lock(root/'worker.lock')
        try:
            with operation(self.repo) as lease, patch.object(worker.subprocess,'Popen',popen):
                controller._launch(home,lease_fd,resume=self.native_home,
                    inherited_fds=(lease.fd,),operation_fd=lease.fd,operation_lease=lease)
        finally:
            os.close(lease_fd)
        self.assertEqual(len(dispatched),1)

    def test_supervisor_reconciles_before_child_and_keeps_final_owner_guard(self):
        from lattice import backup_repository as bridge
        from lattice.snapshot_capture import CaptureLimits
        job=self.control/'job';job.mkdir();(job/'tmp').mkdir();(job/'attempts').mkdir()
        attempt=job/'attempts/successor-attempt';attempt.mkdir()
        source=self.root/'source';source.mkdir()
        self.seed_interrupted(outputs=(job,))
        limits=worker.WorkerLimits(wall_seconds=30,poll_seconds=0.01,max_volume_growth_bytes=16*1024**2)
        capture=CaptureLimits(deadline_seconds=20,min_free_bytes=1,max_spool_bytes=16*1024**2)
        request={'job_id':'private','source':str(source),'limits':asdict(limits),
            'capture_limits':asdict(capture),'backend':{'kind':bridge.KIND,
                'repository':str(self.repo),'control':str(self.control)}}
        worker._atomic(job/'request.json',request)
        launched=[]; dispatched_native=[]
        test=self
        class FinishedPayload:
            pid=os.getpid();returncode=0
            def __init__(self,*args,**kwargs):
                ledger=allocation.current()
                test.assertIsNotNone(ledger)
                dispatched_native.extend(ledger.last['native_descriptors'])
                launched.append(True);self.stdin=io.BytesIO()
                worker._atomic(attempt/'result.json',{'private_fixture':'verified receipt substituted'},observe=False)
            def poll(self):return 0
            def wait(self):return 0
        class NoObservation:
            def __init__(self,*args):pass
            def start(self,*args):pass
            def close(self):pass
        with operation(self.repo) as lease:
            snapshot=self.snapshot(lease)
            fd=os.dup(lease.fd)
            worker_lease=worker._lock(self.root/'worker.lock')
            worker._atomic(attempt/'launch.json',{'operation_fd':fd,'native_takeover':snapshot})
            with patch.object(worker,'_check_binding',lambda request:None), \
                    patch.object(worker,'_generation',lambda home:None), \
                    patch.object(worker,'ObservationFlight',NoObservation), \
                    patch.object(worker.os,'nice',lambda value:0), \
                    patch.object(worker.signal,'signal',lambda *args:None), \
                    patch.object(worker.subprocess,'Popen',FinishedPayload), \
                    patch.object(allocation.subprocess,'run',self.descriptor_query), \
                    patch.object(bridge,'verify_receipt',lambda *args:None), \
                    patch.object(bridge,'record_success',lambda *args:None), \
                    patch.object(bridge,'retire_success',lambda *args:None), \
                    patch.object(worker,'_promote',lambda *args:True):
                worker._supervise(job,'successor-attempt',worker_lease,(fd,))
        terminal=worker._read(attempt/'terminal.json')
        (self.root/'supervisor.json').write_text(json.dumps(terminal,indent=2)+'\n')
        self.assertEqual(terminal['state'],'complete',terminal)
        self.assertEqual(launched,[True])
        self.assertEqual(dispatched_native,[],'predecessors must settle before new payload dispatch')
        self.assertGreaterEqual(terminal['final_owned_growth_bytes'],self.amount)
        self.assertEqual(self.native_rows(),[])

