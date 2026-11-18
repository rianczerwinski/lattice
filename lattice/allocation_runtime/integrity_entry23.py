"""Integrity worker in the existing supervised foreground command slot."""
from pathlib import Path
import os,time
from types import SimpleNamespace

from .boundary20 import require,digest
from .runtime20 import guardian
from .assembly23 import attach_catalog,InheritedOwnership
from .lease21 import inherited
from contextlib import contextmanager
@contextmanager
def private_ownership(home,children):
    import fcntl
    sentinel=home/'ownership';sentinel.mkdir(exist_ok=True,mode=0o700)
    fd=os.open(sentinel,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    try:
        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        os.set_inheritable(fd,True)
        children.owned_fds=(fd,)
        yield
    finally:
        children.owned_fds=()
        os.close(fd)

from .shared23 import SharedMonitor
from .lifecycle23 import wire_monitor
from .ledger23 import native_unlinked
from .writer22 import atomic_json


def child(plan_path,admission_path):
    guardian()
    from lattice.production_writer_boundary import _document
    from lattice.restore_custody import inherited as custody
    from lattice.snapshot_index import JobResources
    plan_ref,plan=_document(plan_path)
    _,admission=_document(admission_path)
    require(plan['action']=='native-integrity' and admission['plan_sha256']==plan_ref['sha256'],
            'integrity worker plan differs')
    config_ref,config=_document(plan['configuration']['ref'])
    require(config_ref==plan['configuration'],'integrity worker configuration changed')
    lease=inherited(required=True)
    require(custody(required=True)==lease,'integrity worker custody differs')
    home=Path(admission['shared_catalog']['root'])
    catalog=attach_catalog(admission,admission_path,home,InheritedOwnership(home,lease,inherited))
    children=SimpleNamespace(owned_fds=())
    descriptor_home=home/('integrity-descriptors-'+Path(admission_path).parent.name+'-'+Path(admission_path).stem)
    catalog.watch(descriptor_home,tree=True);descriptor_home.mkdir(mode=0o700)
    catalog.native_observer=lambda pgid,where:native_unlinked(pgid,descriptor_home)
    temp=home/'integrity-temp';catalog.watch(temp,tree=True);temp.mkdir(exist_ok=True,mode=0o700)
    job=JobResources(directory=temp,max_spool_bytes=admission['monitored_ceiling'],
        deadline=time.monotonic()+config['integrity']['max_seconds'])
    accounting=Path(admission['accounting'])
    catalog.admit_cohort([accounting,accounting.with_name(accounting.name+'.next')])
    from .accounting22 import BootstrapAccounting
    bootstrap=BootstrapAccounting(job,home,accounting,str(admission_path),atomic_json,trial=admission['trial'])
    try:
        with job.activate(),bootstrap.active():
            bootstrap.verify_files(plan['helpers'])
            # Ordinary operator imports load the worker implementation. Keep
            # that work inside existing progress-based startup accounting.
            from lattice.backup_operator import configuration
            configuration(Path(config_ref['ref']))
            bootstrap.advance('configuration-validated')
            from lattice.backup_integrity import run
            with private_ownership(home,children):
                monitor=SharedMonitor(job,[home],Path(admission['accounting']),str(admission_path),atomic_json,
                    inventory=catalog,trial=admission['trial'],bootstrap=bootstrap)
                wire_monitor(monitor,catalog,inherited_fds=(lease['fd'],*children.owned_fds))
                with monitor.active():return run(config,lease_fds=(lease['fd'],))
    finally:catalog.close()


if __name__=='__main__':
    import argparse,json
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan',type=Path,required=True)
    parser.add_argument('--admission',type=Path,required=True)
    args=parser.parse_args()
    print(json.dumps(child(args.plan.resolve(strict=True),args.admission.resolve(strict=True)),sort_keys=True))


def scheduled(config_path, fd, storage):
    """Borrow the scheduled wrapper's reservation; use its existing supervisor.

    No installer, schedule, repository lease, or reservation is created here.
    The selected backup subtree must contain the complete repository/control
    domain; a source-data ancestor is never silently selected for observation.
    """
    import json,sys,uuid,shutil
    from lattice.backup_operator import configuration
    from lattice.production_writer_boundary import _document,admission as writer_admission
    from lattice.snapshot_repository import RepositoryLimits,document
    from lattice.snapshot_capture import CaptureLimits
    from lattice.installed_accounting import SOURCES
    from .common21 import save_new
    from .accounting22 import Inventory
    from .assembly23 import resource_admission,ParentReconciliation,parent_policy
    from .lease21 import KEY,identity,InheritedSubprocess
    from .supervise26 import control_paths
    config_path,config=configuration(Path(config_path))
    bound=writer_admission(config)
    require(bound is not None,'scheduled integrity needs protected admission')
    repository,control=bound['roots']['repository'],bound['roots']['control']
    root=Path(os.path.commonpath((repository,control)))
    source=Path(config['source'])
    require(not source.is_relative_to(root) and not root.is_relative_to(source),
            'integrity allocation domain overlaps live conversation source')
    require(root not in (repository,control),'separate backup domain parent required')
    # Resolve the actual open reservation in its owning storage registry. This
    # does not reopen it for custody, acquire another lease, or edit its record.
    info=os.fstat(fd)
    directory=storage.STATE/'reservations'/str(info.st_dev)
    matches=[p for p in directory.glob('*.json') if (p.stat().st_dev,p.stat().st_ino)==(info.st_dev,info.st_ino)]
    require(len(matches)==1,'scheduled reservation description unresolved')
    lease=identity(fd,matches[0]);previous=os.environ.get(KEY)
    os.environ[KEY]=json.dumps(lease,sort_keys=True)
    catalog=None
    try:
        require(inherited(required=True)==lease,'scheduled custody differs')
        record=json.loads(os.pread(fd,65536,0))
        budget=config['integrity'];growth_budget=budget['reservation_bytes']
        from lattice.snapshot_index import SnapshotResourceRefusal
        if record['plannedBytes']<growth_budget:
            raise SnapshotResourceRefusal('scheduled reservation below integrity budget')
        floor=max(RepositoryLimits(**config['backend'].get('limits',{})).min_free_bytes,
                  CaptureLimits(**config['capture_limits']).min_free_bytes)
        if record['reserveBytes']<floor:
            raise SnapshotResourceRefusal('scheduled operating reserve below configured floor')
        home=root/('integrity-caller-'+uuid.uuid4().hex);home.mkdir(mode=0o700)
        index=root/'immutable-index.jsonl'
        # Inventory's native absent-index case observes every named allocation;
        # integrity neither invents immutable members nor appends this index.
        package=Path(__import__('lattice.backup_integrity',fromlist=['x']).__file__).parent
        names={*SOURCES,'backup_integrity','protected_integrity'}
        plan=home/'plan.json'
        runtime=Path(__file__).resolve().parent
        helpers={str(p):digest(p) for p in runtime.glob('*.py')}
        ownership=root/'ownership';ownership.mkdir(exist_ok=True,mode=0o700)
        inventory=Inventory(root,index);baseline,_=inventory.sample()
        # Freeze retained credit once, before new catalog/worker allocations.
        # Total-owned monitoring continues without rebasing or disposal credit.
        ceiling=baseline+growth_budget
        allocation_budget=dict(retained_bytes=baseline,growth_bytes=growth_budget,reservation=record)
        inventory.register(plan)
        save_new(plan,dict(action='native-integrity',allocation_budget=allocation_budget,configuration=_document(config_path)[0],helpers=helpers,
            package={'lattice.'+n:dict(path=str(package/(n+'.py')),sha256=digest(package/(n+'.py'))) for n in names}))
        admission=home/'admission.json';accounting=home/'accounting.json';evidence=home/'supervision'
        trial=dict(floor_bytes=floor,planned_bytes=record['plannedBytes'],admission_free_bytes=shutil.disk_usage(root).free)
        catalog=resource_admission(inventory,admission,InheritedOwnership(root,lease,inherited),plan,
            dict(unit='native-integrity',allocation_budget=allocation_budget,monitored_ceiling=ceiling,accounting=str(accounting),trial=trial))
        descriptor_home=home/'parent-descriptors'
        catalog.watch(descriptor_home,tree=True);descriptor_home.mkdir(mode=0o700)
        catalog.native_observer=lambda pgid,unused:native_unlinked(pgid,descriptor_home)
        catalog.admit_cohort([accounting,accounting.with_name(accounting.name+'.next'),*control_paths(evidence)])
        runtime=Path(__file__).resolve().parent
        from . import supervise26 as supervisor
        supervisor.subprocess=InheritedSubprocess(lease)
        seconds=budget['max_seconds']
        # Existing default resource limits, with the selected operator's tighter
        # explicit limits when supplied. No second policy/configuration engine.
        rss=config['worker_limits'].get('max_rss_bytes',512*1024*1024)
        args=SimpleNamespace(evidence=evidence,cwd=root,root=[root],target_record=None,target_parent=None,
            seconds=seconds,bytes=ceiling,free_floor=floor,admit_free=floor,rss_bytes=rss,interval=1,
            command=[sys.executable,'-B','-m','lattice.allocation_runtime.integrity_entry23','--plan',str(plan),'--admission',str(admission)],
            owned_roots=[root],ownership_repository=ownership,accounting=accounting,accounting_identity=str(admission))
        supervisor.inventory=catalog
        from .common21 import verify_files
        verify_files(helpers)
        with ParentReconciliation(catalog,time.monotonic()+seconds) as reconciliation:
            supervisor.storage_policy=parent_policy(catalog,trial,reconciliation)
            supervisor.enforce_fresh=supervisor.storage_policy.enforce_fresh
            code=supervisor.run(args)
        if code!=0:
            settlement=json.loads((evidence/'result.json').read_bytes())
            teardown=settlement['teardown']
            # Only explicit resource controls can defer, after proven teardown.
            # Accounting/authority/descendant failures remain strict.
            detail=settlement['cause'].get('detail',{})
            resource=(settlement['cause']['kind']=='resource_or_accounting_refusal'
                and detail.get('type')=='RuntimeError'
                and detail.get('message') in {'owned_storage_budget','owned_storage_budget after worker reap',
                    'free_floor','admission_free_floor','shared_volume_trial_pressure',
                    # valid_sample checks exact execution identity before
                    # propagating the child's original accounting failure.
                    'owned accounting unavailable: '+str(dict(type='RuntimeError',message='owned_storage_budget'))})
            if (resource and not settlement['termination_uncertain']
                    and not teardown['remaining'] and teardown['lease_free']):
                raise SnapshotResourceRefusal('scheduled integrity resource deferral: '+detail['message'])
            require(False,'scheduled integrity supervisor refused; inspect '+str(evidence/'result.json'))
        result=document(control/'scheduled-integrity.json')
        require(result['state'] in ('complete','deferred'),'scheduled integrity unfinished')
        return result
    finally:
        if catalog is not None:catalog.close()
        if previous is None:os.environ.pop(KEY,None)
        else:os.environ[KEY]=previous
