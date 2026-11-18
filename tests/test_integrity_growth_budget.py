"""R60 application boundary: retained credit, fixed growth, optional capture."""
import importlib.util,json,os,sys
from pathlib import Path
from types import SimpleNamespace
import pytest
from integrity_fixtures import save
from test_protected_integrity import scheduled_fixture
from lattice import backup_operator,installed_accounting
from lattice.production_writer_boundary import _document,MARKER
from lattice.snapshot_index import SnapshotResourceRefusal


def configure(s,config,*,retained=True):
    if retained:
        (s.paths['repository']/'retained-fixture').write_bytes(b'r'*(8*1024*1024))
    config['integrity']['reservation_bytes']=4*1024*1024
    path=s.root/'operator.json';save(path,config)
    qpath=s.root/'admission.json';q=json.loads(qpath.read_bytes())
    q['allocation_accounting']['supported_writers']['configuration']=_document(path)[0];save(qpath,q)
    for p in s.paths.values():save(p/MARKER,dict(qualification=_document(qpath)[0]))


def wrapper_capture(s,config,storage,mp,*,expected):
    path=Path(__file__).resolve().parents[1]/'ops/lattice_backup.py'
    storage.__file__=__file__;storage.OPERATING_RESERVE=1
    mp.setitem(sys.modules,'storage',storage)
    spec=importlib.util.spec_from_file_location('growth_wrapper',path)
    wrapper=importlib.util.module_from_spec(spec);spec.loader.exec_module(wrapper)
    mp.setenv('LATTICE_DATA_DIR',config['source'])
    mp.setattr(sys,'argv',[str(path),'--data-root',config['source'],'--operator-config',str(s.root/'operator.json')])
    mp.setattr(backup_operator,'verifier_module',lambda:None)
    mp.setattr(backup_operator,'managed_controller',lambda config:SimpleNamespace(root=s.paths['worker_root']))
    captured=[];errors=[]
    mp.setattr(wrapper,'execute',lambda data,files,roots,invoke,**kw:invoke(s.fd))
    class CaptureBoundary(Exception):pass
    def capture(*args,**kw):
        captured.append(True)
        raise CaptureBoundary
    mp.setattr(backup_operator,'start',capture)
    try:wrapper.main()
    except CaptureBoundary:pass
    except (OSError,RuntimeError) as error:errors.append(repr(error))
    assert captured, 'capture did not progress through optional integrity: '+repr(errors)
    homes=list(s.root.glob('integrity-caller-*'));assert len(homes)==1
    home=homes[0];receipt=json.loads((home/'admission.json').read_bytes())
    budget=receipt['allocation_budget']
    assert budget['retained_bytes']>budget['growth_bytes']==4*1024*1024
    assert receipt['monitored_ceiling']==budget['retained_bytes']+budget['growth_bytes']
    assert budget['reservation']==json.loads(os.pread(s.fd,65536,0))
    if expected=='complete':
        result=json.loads((s.paths['control']/'scheduled-integrity.json').read_bytes())
        assert result['state']=='complete','retained data prevented actual integrity completion'
        observation=result.get('allocation',{})
        assert json.loads((home/'accounting.json').read_bytes())['charged_bytes']<receipt['monitored_ceiling']
    else:
        settlement=json.loads((home/'supervision/result.json').read_bytes())
        assert settlement['cause']['detail']['message']=='owned_storage_budget'
        assert not settlement['termination_uncertain'] and settlement['teardown']['lease_free']
    return home


def test_retained_above_growth_actual_wrapper_progresses(tmp_path,monkeypatch):
    with scheduled_fixture(tmp_path,monkeypatch) as (s,config,storage):
        configure(s,config)
        wrapper_capture(s,config,storage,monkeypatch,expected='complete')


def test_excess_growth_defers_actual_wrapper(tmp_path,monkeypatch):
    from lattice.allocation_runtime import supervise26
    original=supervise26.run
    def grow(args):
        path=args.cwd/'new-growth'
        supervise26.inventory.admit_cohort([path]);path.write_bytes(b'g'*(5*1024*1024))
        return original(args)
    monkeypatch.setattr(supervise26,'run',grow)
    with scheduled_fixture(tmp_path,monkeypatch) as (s,config,storage):
        configure(s,config)
        wrapper_capture(s,config,storage,monkeypatch,expected='deferred')


@pytest.mark.parametrize('detail,uncertain',[(dict(type='RuntimeError',message='descriptor observation unavailable'),False),(dict(type='RuntimeError',message='owned_storage_budget'),True)])
def test_nonresource_and_unsettled_remain_strict(tmp_path,monkeypatch,detail,uncertain):
    from lattice.allocation_runtime import supervise26
    from lattice.protected_integrity import scheduled
    def refused(args):
        args.evidence.mkdir()
        save(args.evidence/'result.json',dict(cause=dict(kind='resource_or_accounting_refusal',detail=detail),termination_uncertain=uncertain,teardown=dict(remaining=[],lease_free=True)))
        return 124
    monkeypatch.setattr(supervise26,'run',refused)
    with scheduled_fixture(tmp_path,monkeypatch) as (s,config,storage):
        configure(s,config)
        with pytest.raises(RuntimeError,match='supervisor refused'):
            scheduled(s.root/'operator.json',s.fd,storage)


def test_corruption_remains_strict_through_optional_wrapper(tmp_path,monkeypatch):
    import test_protected_integrity as original
    native=original.NATIVE.replace("elif args[0]=='snapshots':print('[]')", "elif args[0]=='snapshots':print(json.dumps([dict(id='b'*64)] if args[-1]=='lattice-purpose:health' else []))\nelif args[0]=='dump':sys.stdout.write(json.dumps(dict(repository_id='a'*64,repository_blocked=True,failed_snapshot='c'*64),sort_keys=True,separators=(',',':'),ensure_ascii=False))")
    monkeypatch.setattr(original,'NATIVE',native)
    with scheduled_fixture(tmp_path,monkeypatch) as (s,config,storage):
        configure(s,config)
        with pytest.raises(AssertionError,match='capture did not progress.*supervisor refused'):
            wrapper_capture(s,config,storage,monkeypatch,expected='complete')
        result=json.loads((s.paths['control']/'scheduled-integrity.json').read_bytes())
        assert result['state']=='failed' and 'known repository corruption' in result['error']['message']
        assert result['coverage'] is None
        assert list(s.paths['control'].glob('integrity-*/failure-*.json'))


@pytest.mark.parametrize('message',['owned_storage_budget',"owned accounting unavailable: "+str(dict(type='RuntimeError',message='owned_storage_budget'))])
def test_settled_resource_envelope_is_typed(tmp_path,monkeypatch,message):
    from lattice.allocation_runtime import supervise26
    from lattice.protected_integrity import scheduled
    def refused(args):
        args.evidence.mkdir()
        save(args.evidence/'result.json',dict(cause=dict(kind='resource_or_accounting_refusal',detail=dict(type='RuntimeError',message=message)),termination_uncertain=False,teardown=dict(remaining=[],lease_free=True)))
        return 124
    monkeypatch.setattr(supervise26,'run',refused)
    with scheduled_fixture(tmp_path,monkeypatch) as (s,config,storage):
        configure(s,config)
        with pytest.raises(SnapshotResourceRefusal,match='resource deferral'):
            scheduled(s.root/'operator.json',s.fd,storage)


@pytest.mark.parametrize('side',['parent','child'])
def test_authorized_retirement_cannot_fund_growth(tmp_path,monkeypatch,side):
    """Eight retained MiB may retire; five new MiB still exceed four MiB."""
    import shutil,time
    from lattice.payload_scratch import PayloadScratch,drain
    from lattice.repository_operation import operation
    from lattice.allocation_runtime.accounting22 import Inventory,supervisor_policy
    from lattice.allocation_runtime.shared23 import SharedCatalog,SharedMonitor
    from lattice.allocation_runtime.writer22 import atomic_json
    from lattice.restore_custody import inherited
    from lattice.snapshot_index import JobResources
    root=tmp_path/'owned';root.mkdir()
    repository=root/'repository';repository.mkdir()
    control=root/'control';control.mkdir()
    s=SimpleNamespace(root=root,paths=dict(repository=repository,control=control))
    with operation(root) as allocation_lease:
        with operation(repository) as lease:
            binding=dict(owner='retirement-regression')
            payload=s.paths['control']/('readback-'+'0'*32)
            with __import__('contextlib').closing(PayloadScratch(s.paths['repository'],s.paths['control'],'scrub-retained',binding,lease)) as scratch:
                assert scratch.claim(payload,'readback')
                payload.mkdir();(payload/'retained').write_bytes(b'r'*(8*1024*1024))
                scratch.created(payload);scratch.ready(payload)
                scratch.authorize(dict(binding=binding,outcome='success',**{n:'a'*64 for n in ('receipt_sha256','request_sha256','repository_id','snapshot','checkpoint_sha256')}))
            inventory=Inventory(s.root,s.root/'immutable-index.jsonl');retained,_=inventory.sample()
            catalog=SharedCatalog(s.root/'growth-catalog',root=s.root,index=inventory.index,execution='retirement-regression',
                lease=allocation_lease,baseline=inventory,growth_budget=4*1024*1024)
            try:
                catalog.sample();before=catalog.enforce_growth()
                retired=drain(s.paths['repository'],s.paths['control'],lease)
                assert retired and not payload.exists(),'authorized retained scratch was not retired'
                path=s.root/'new-growth';catalog.admit_cohort([path])
                path.write_bytes(b'g'*(5*1024*1024))
                catalog.sample()
                # Independent planted byte counts, no subtraction of retained data.
                assert catalog.positive_growth_bytes>=5*1024*1024,'retirement erased positive growth'
                assert catalog.positive_growth_bytes>=before
                total,_=catalog.sample()
                assert total<retained+4*1024*1024,'fixture did not expose subtraction bug'
                if side=='parent':
                    args=SimpleNamespace(free_floor=1,admit_free=1,bytes=retained+4*1024*1024,accounting=s.root/'absent',accounting_identity='retirement-regression')
                    def check():
                        supervisor_policy(catalog)(args,{},growth=0,volumes=[dict(free_bytes=shutil.disk_usage(s.root).free)],first=True,final=False)
                else:
                    job=JobResources(directory=s.root,max_spool_bytes=retained+4*1024*1024,deadline=time.monotonic()+10)
                    monitor=SharedMonitor(job,[s.root],s.root/'growth-accounting.json','retirement-regression',atomic_json,inventory=catalog)
                    catalog.admit_cohort([monitor.path])
                    # Anonymous descriptors are outside this named-inode claim.
                    monitor.probe=SimpleNamespace(sample=lambda:None,anonymous_error=None,anonymous_bytes=0,anonymous_allocated_bytes=0,metrics=lambda:{})
                    def check():monitor.sample()
                with pytest.raises(RuntimeError,match='owned_storage_budget'):check()
                high=catalog.positive_growth_bytes
                path.write_bytes(b'g'*1024)
                catalog.sample();assert catalog.positive_growth_bytes>=high,'shrink refunded growth'
                replacement=s.root/'replacement';catalog.admit_cohort([replacement])
                replacement.write_bytes(b'n'*(2*1024*1024));os.replace(replacement,path)
                catalog.sample();assert catalog.positive_growth_bytes>=high+2*1024*1024,'replacement refreshed inode base'
                # Rename the same inode away and back: its maximum is never refunded.
                moved=s.root/'moved';catalog.admit_cohort([moved]);path.rename(moved)
                catalog.sample();assert catalog.positive_growth_bytes>=high+2*1024*1024
                with pytest.raises(RuntimeError,match='owned_storage_budget'):check()
                disposal=control/('readback-'+'1'*32);catalog.watch(disposal,tree=True)
                with __import__('contextlib').closing(PayloadScratch(repository,control,'scrub-new',binding,lease)) as scratch:
                    assert scratch.claim(disposal,'readback')
                    disposal.mkdir();(disposal/'new').write_bytes(b'x'*(1024*1024))
                    scratch.created(disposal);scratch.ready(disposal)
                    scratch.authorize(dict(binding=binding,outcome='success',**{n:'b'*64 for n in ('receipt_sha256','request_sha256','repository_id','snapshot','checkpoint_sha256')}))
                catalog.sample();before_disposal=catalog.positive_growth_bytes
                assert before_disposal>=high+3*1024*1024
                new_retired=drain(repository,control,lease)
                assert new_retired and not disposal.exists()
                catalog.sample()
                assert catalog.positive_growth_bytes>=before_disposal,'disappearance refunded positive growth'
                with pytest.raises(RuntimeError,match='owned_storage_budget'):check()
                save(s.root/'growth-result.json',dict(side=side,retained=retained,total_owned=total,positive_growth=catalog.positive_growth_bytes,retired=retired,new_retired=new_retired))
            finally:catalog.close()
