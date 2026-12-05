"""Parent-only composition of the existing reservation, catalog and supervisor.

No backend is run by importing this module. The explicit parent command launches
one native pytest case; no retry or cleanup is performed here.
"""
from contextlib import contextmanager
import argparse
import fcntl
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import time
from types import SimpleNamespace

GIB = 1024**3
GROWTH = 128*1024**2
SECONDS = 180
RSS = 512*1024**2


def save(path, value):
    from lattice.allocation_runtime.writer22 import atomic_json
    atomic_json(Path(path), value)


def attach():
    from lattice.allocation_runtime.assembly23 import attach_catalog, InheritedOwnership
    from lattice.allocation_runtime.lease21 import inherited
    from lattice.restore_custody import inherited as custody
    path = Path(os.environ['LATTICE_POPULATED_PARENT_ADMISSION'])
    receipt = json.loads(path.read_bytes())
    item = json.loads(os.environ['LATTICE_POPULATED_PARENT_LEASE'])
    assert inherited(required=True) == custody(required=True) == item
    home = Path(receipt['shared_catalog']['root'])
    cat = attach_catalog(receipt, path, home, InheritedOwnership(home, item, inherited))
    from lattice.production_writer_boundary import _document
    plan_ref, plan = _document(receipt['plan']['ref'])
    assert plan_ref == receipt['plan'] and plan_ref['sha256'] == receipt['plan_sha256']
    assert receipt['allocation_budget'] == plan['allocation_budget']
    bases = sorted([dev, ino, born, amount] for dev, ino, born, amount in cat.db.execute('SELECT dev,ino,birth,amount FROM inode_bases'))
    preserved = {tuple(row[:3]): row[3] for row in bases}
    assert all(preserved.get(tuple(row[:3])) == row[3] for row in plan['preserved_inode_bases'])
    return path, receipt, item, cat


@contextmanager
def preparation(root):
    """Keep initialization and both seed admissions inside real custody/Completion."""
    from lattice.snapshot_index import JobResources
    from lattice.allocation_runtime.shared23 import SharedMonitor
    from lattice.allocation_runtime.lifecycle23 import wire_monitor
    from lattice.allocation_runtime.ledger23 import native_unlinked
    path, receipt, item, cat = attach()
    assert Path(root).is_relative_to(cat.root)
    descriptor_home=cat.root/'seed-descriptors'
    cat.watch(descriptor_home,tree=True);descriptor_home.mkdir(exist_ok=True)
    cat.native_observer=lambda pgid,home:native_unlinked(pgid,descriptor_home)
    fd=int(os.environ['LATTICE_POPULATED_OWNERSHIP_FD'])
    job=JobResources(directory=cat.root,max_spool_bytes=receipt['monitored_ceiling'],deadline=float(os.environ['LATTICE_POPULATED_DEADLINE']))
    monitor=SharedMonitor(job,[cat.root],cat.root/'seed-accounting.json',str(path),save,inventory=cat)
    wire_monitor(monitor,cat,inherited_fds=(item['fd'],fd))
    try:
        with job.activate(),monitor.active():yield item['fd']
    finally:cat.close()


def child():
    # Publish actual accounting before pytest imports. The original parent
    # freshness deadline applies; this does not create a heartbeat grace.
    from lattice.snapshot_index import JobResources
    from lattice.allocation_runtime.accounting26 import AllocationMonitor
    path, receipt, item, cat=attach()
    ownership=cat.root/'ownership'
    assert ownership.is_dir()
    fd=os.open(ownership,os.O_RDONLY|os.O_DIRECTORY)
    fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
    os.environ['LATTICE_POPULATED_OWNERSHIP_FD']=str(fd)
    job=JobResources(directory=cat.root,max_spool_bytes=receipt['monitored_ceiling'],deadline=float(os.environ['LATTICE_POPULATED_DEADLINE']))
    finished=False
    def accounting_save(p,value):
        # Native monitor supplies the measurement/error; parent readiness adds
        # its existing phase fields, with completion only after pytest returns.
        value.update(accounting_state='ready',final_reconciliation=finished)
        save(p,value)
    monitor=AllocationMonitor(job,[cat.root],Path(receipt['accounting']),str(path),accounting_save)
    try:
        with job.activate(),monitor.active():
            import pytest
            source=Path(__file__).resolve().parents[1]
            result=pytest.main(['-s','-q','-x','-c','/dev/null','-p','no:cacheprovider',
                '-o','tmp_path_retention_policy=all',str(source/'tests/integrity_populated_native_case.py')+'::test_real_populated_protected_integrity',
                '--basetemp='+str(cat.root/'fixture'),'--junitxml='+str(cat.root/'checks.xml')])
            finished=True
            return result
    finally:cat.close();os.close(fd)


def parent(home, storage_path):
    from lattice.allocation_runtime.accounting22 import Inventory
    from lattice.allocation_runtime.assembly23 import resource_admission, InheritedOwnership, ParentReconciliation, parent_policy
    from lattice.allocation_runtime.lease21 import identity, inherited, InheritedSubprocess, KEY
    from lattice.allocation_runtime.ledger23 import native_unlinked
    from lattice.allocation_runtime import supervise26 as supervisor
    from lattice.production_writer_boundary import _document
    # Load the existing owning tool, never a fixture implementation.
    spec=importlib.util.spec_from_file_location('populated_storage',storage_path)
    storage=importlib.util.module_from_spec(spec);spec.loader.exec_module(storage)
    home=home.resolve();home.mkdir(mode=0o700,parents=False,exist_ok=False)
    floor=storage.OPERATING_RESERVE
    assert floor >= 10*GIB
    with storage.reservation(home,GROWTH,owner='lattice-populated-integrity-qualification',state=storage.STATE,reserve_bytes=floor) as fd:
        info=os.fstat(fd)
        matches=[p for p in (storage.STATE/'reservations'/str(info.st_dev)).glob('*.json') if (p.stat().st_dev,p.stat().st_ino)==(info.st_dev,info.st_ino)]
        assert len(matches)==1
        item=identity(fd,matches[0]);os.environ[KEY]=json.dumps(item)
        os.environ['LATTICE_POPULATED_PARENT_LEASE']=json.dumps(item)
        record=json.loads(os.pread(fd,65536,0))
        inventory=Inventory(home,home/'immutable-index.jsonl');baseline,_=inventory.sample()
        ceiling=baseline+GROWTH
        plan=home/'plan.json';inventory.register(plan)
        source=Path(__file__).resolve().parents[1]
        # Verify the frozen complete source before dispatch, excluding runtime
        # records and credentials. Native binary identity is checked in the test.
        manifest=source.parent/'source-manifest.json'
        files=json.loads(manifest.read_bytes())
        for name,expected in files.items():
            assert hashlib.sha256((source/name).read_bytes()).hexdigest()==expected,name
        save(plan,dict(action='populated-qualification',source_manifest=_document(manifest)[0],
            storage=dict(path=str(storage_path),sha256=hashlib.sha256(storage_path.read_bytes()).hexdigest()),binary=dict(path=os.environ['LATTICE_QUALIFICATION_RESTIC'],sha256=os.environ['LATTICE_QUALIFICATION_RESTIC_SHA256']),
            allocation_budget=dict(retained_bytes=baseline,growth_bytes=GROWTH,reservation=record),
            preserved_inode_bases=sorted([*key, amount] for key,amount in inventory.retained_inodes.items()),
            accounting_interface='C30 preserved inode bases and monotone positive maxima; outer total-owned supervision',seconds=SECONDS,rss_bytes=RSS))
        admission=home/'admission.json';accounting=home/'accounting.json'
        trial=dict(floor_bytes=floor,planned_bytes=GROWTH,admission_free_bytes=record['admittedFreeBytes'])
        cat=resource_admission(inventory,admission,InheritedOwnership(home,item,inherited),plan,
            dict(unit='populated-qualification',plan=_document(plan)[0],allocation_budget=dict(retained_bytes=baseline,growth_bytes=GROWTH,reservation=record),monitored_ceiling=ceiling,accounting=str(accounting),trial=trial))
        # This entire fresh evidence home is the exact owned scratch domain.
        # It contains no source input, live store, or immutable population.
        cat.watch(home,tree=True)
        descriptors=home/'parent-descriptors';descriptors.mkdir()
        cat.native_observer=lambda pgid,where:native_unlinked(pgid,descriptors)
        ownership=home/'ownership';ownership.mkdir()
        os.environ['LATTICE_POPULATED_PARENT_ADMISSION']=str(admission)
        os.environ['LATTICE_POPULATED_DEADLINE']=str(time.monotonic()+SECONDS)
        os.environ['LATTICE_RESTORE_FOREGROUND']='1'
        supervisor.inventory=cat;supervisor.subprocess=InheritedSubprocess(item)
        args=SimpleNamespace(evidence=home/'supervision',cwd=home,root=[home],target_record=None,target_parent=None,
            seconds=SECONDS,bytes=ceiling,free_floor=floor,admit_free=floor,rss_bytes=RSS,interval=1,
            command=[sys.executable,'-B',str(Path(__file__).resolve()),'--child'],owned_roots=[home],
            ownership_repository=ownership,accounting=accounting,accounting_identity=str(admission))
        try:
            with ParentReconciliation(cat,time.monotonic()+SECONDS) as reconciliation:
                supervisor.storage_policy=parent_policy(cat,trial,reconciliation)
                supervisor.enforce_fresh=supervisor.storage_policy.enforce_fresh
                result=supervisor.run(args)
            settlement=json.loads((home/'supervision/result.json').read_bytes())
            assert result==0 and settlement['complete'] and not settlement['termination_uncertain'],settlement
            assert settlement['teardown']['remaining']==[] and settlement['teardown']['lease_free']
            return result
        finally:cat.close()


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--child',action='store_true')
    parser.add_argument('--evidence',type=Path)
    parser.add_argument('--storage',type=Path)
    args=parser.parse_args()
    if args.child:sys.exit(child())
    if args.evidence is None or args.storage is None:parser.error('--evidence and --storage required')
    sys.exit(parent(args.evidence,args.storage.resolve(strict=True)))
