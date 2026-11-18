"""Actual producer, shared observer and public integrity; tiny native metadata."""
from contextlib import contextmanager
import hashlib,json,os,time
from pathlib import Path
import pytest
from integrity_fixtures import scenario,save
from lattice.production_writer_boundary import _document,MARKER
from lattice.restore_custody import inherited,KEY
from lattice import backup_integrity,backup_operator,installed_accounting
from lattice.snapshot_index import JobResources
from lattice.allocation_runtime.accounting22 import Inventory
from lattice.allocation_runtime.assembly23 import resource_admission,InheritedOwnership
from lattice.allocation_runtime.shared23 import SharedMonitor
from lattice.allocation_runtime.lifecycle23 import wire_monitor
from lattice.allocation_runtime.writer22 import atomic_json

NATIVE='''
import json,sys
args=sys.argv[6:]
if args==['cat','config']:print(json.dumps(dict(id='a'*64)))
elif args[0]=='snapshots':print('[]')
else:raise AssertionError('unexpected native operation')
'''

@contextmanager
def assembled(tmp,mp,*,corrupt=False,prepare=None,max_bytes=1024):
 native=NATIVE
 if corrupt:
  native=native.replace("elif args[0]=='snapshots':print('[]')", "elif args[0]=='snapshots':print(json.dumps([dict(id='b'*64)] if args[-1]=='lattice-purpose:health' else []))\nelif args[0]=='dump':sys.stdout.write(json.dumps(dict(repository_id='a'*64,repository_blocked=True,failed_snapshot='c'*64),sort_keys=True,separators=(',',':'),ensure_ascii=False))")
 with scenario(tmp,mp,native_body=native,prepare=prepare) as s:
  config_path=tmp/'operator.json';config=json.loads(config_path.read_bytes())
  config.update(contract_version='BackupOperator/1.0',reason='bounded synthetic integrity',worker_limits={'wall_seconds':45},capture_limits={'min_free_bytes':1},max_age_seconds=3600,volume_reservation_required=True,
   integrity=dict(max_bytes=max_bytes,max_seconds=40,max_enroll_batches=2,catalog_bytes=1024*1024,metadata_records=16,reservation_bytes=32*1024*1024))
  config['backend']['limits']=dict(min_free_bytes=1,command_seconds=10)
  save(config_path,config)
  qualification=tmp/'admission.json';q=json.loads(qualification.read_bytes())
  q['allocation_accounting']['supported_writers']['configuration']=_document(config_path)[0];save(qualification,q)
  for p in s.paths.values():save(p/MARKER,dict(qualification=_document(qualification)[0]))
  plan_path=tmp/'integrity-plan.json'
  names={*installed_accounting.SOURCES,'backup_integrity','protected_integrity'}
  package=Path(backup_integrity.__file__).parent
  save(plan_path,dict(action='native-integrity',configuration=_document(config_path)[0],package={'lattice.'+n:dict(path=str(package/(n+'.py')),sha256=hashlib.sha256((package/(n+'.py')).read_bytes()).hexdigest()) for n in names}))
  inventory=Inventory(tmp,s.cat.index);inventory.sample()
  baseline,_=inventory.sample()
  record=json.loads(os.pread(s.fd,65536,0));record.update(plannedBytes=4*1024**3,reserveBytes=1)
  raw=__import__('lattice.canonical',fromlist=['canonical_bytes']).canonical_bytes(record)
  os.ftruncate(s.fd,0);os.pwrite(s.fd,raw,0)
  allocation_budget=dict(retained_bytes=baseline,growth_bytes=config['integrity']['reservation_bytes'],reservation=record)
  plan=json.loads(plan_path.read_bytes());plan['allocation_budget']=allocation_budget;save(plan_path,plan)
  ceiling=baseline+allocation_budget['growth_bytes']
  path=tmp/'integrity-admission.json'
  cat=resource_admission(inventory,path,InheritedOwnership(tmp,inherited(required=True),inherited),plan_path,dict(unit='native-integrity',allocation_budget=allocation_budget,monitored_ceiling=ceiling))
  # C30 admission bases belong to inode identities, not surviving paths.
  assert cat.growth_budget==allocation_budget['growth_bytes']
  preserved=dict(((dev,ino,birth),amount) for dev,ino,birth,amount in cat.db.execute('SELECT dev,ino,birth,amount FROM inode_bases'))
  assert all(preserved.get(key)==amount for key,amount in inventory.retained_inodes.items())
  from lattice.allocation_runtime.ledger23 import native_unlinked
  descriptor_home=tmp/'parent-descriptors';cat.watch(descriptor_home,tree=True);descriptor_home.mkdir()
  cat.native_observer=lambda pgid,home:native_unlinked(pgid,descriptor_home)
  ownership=tmp/'integrity-ownership';ownership.mkdir()
  import fcntl
  fd=os.open(ownership,os.O_RDONLY|os.O_DIRECTORY);fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
  job=JobResources(directory=tmp,max_spool_bytes=ceiling,deadline=time.monotonic()+45)
  monitor=SharedMonitor(job,[tmp],tmp/'integrity-accounting.json',str(path),atomic_json,inventory=cat)
  parent=os.environ.get('LATTICE_POPULATED_PARENT_LEASE')
  parent_fds=(json.loads(parent)['fd'],) if parent else ()
  wire_monitor(monitor,cat,inherited_fds=(s.fd,fd,*parent_fds))
  try:
   with job.activate(),monitor.active():yield s,config,cat,monitor
  finally:cat.close();os.close(fd)

def test_public_actual_integrity(tmp_path,monkeypatch):
 with assembled(tmp_path,monkeypatch) as (s,config,cat,monitor):
  assert backup_operator.main(['integrity','--config',str(tmp_path/'operator.json'),'--lease-fd',str(s.fd)])==0,'public integrity did not complete'
  result=json.loads((s.paths['control']/'scheduled-integrity.json').read_bytes())
  assert result['state']=='complete' and result['coverage']['population_bytes']==0
  assert result['coverage']['oldest_verified_epoch'] is None,'empty population fabricated freshness'
  assert (s.paths['control']/result['invocation']/'request.json').is_file()
  assert list(s.paths['control'].glob('native-*/settlement.json')),'native Completion absent'
  assert not list(cat.db.execute("SELECT k FROM state WHERE k LIKE 'native:%'"))
  assert monitor.charge>0 and cat.get('watch:'+str(s.paths['control'])) is None

@pytest.mark.parametrize('mode',['custody','coverage','stale'])
def test_missing_authority_refuses_before_effect(tmp_path,monkeypatch,mode):
 with assembled(tmp_path,monkeypatch) as (s,config,cat,monitor):
  original_custody=os.environ[KEY]
  if mode=='custody':monkeypatch.delenv(KEY)
  elif mode=='coverage':
   monkeypatch.setattr(backup_integrity,'active',None,raising=False)
   # The actual public entry must reject a missing observer, independently of
   # the monitor that continues to account for the fixture's own lifetime.
   from lattice import backup_allocation
   monkeypatch.setattr(backup_allocation,'current',lambda:None)
  else:(tmp_path/'integrity-plan.json').write_bytes((tmp_path/'integrity-plan.json').read_bytes()+b' ')
  with pytest.raises((OSError,RuntimeError),match='custody|lease|monitor|plan|reservation'):
   backup_integrity.run(config,lease_fds=(s.fd,))
  assert not list(s.paths['control'].glob('native-*'))
  assert not (s.paths['control']/'scheduled-integrity.json').exists()
  monkeypatch.setenv(KEY,original_custody)


def test_native_corruption_refuses_and_retains_failure(tmp_path,monkeypatch):
 with assembled(tmp_path,monkeypatch,corrupt=True) as (s,config,cat,monitor):
  assert backup_operator.main(['integrity','--config',str(tmp_path/'operator.json'),'--lease-fd',str(s.fd)])==1
  result=json.loads((s.paths['control']/'scheduled-integrity.json').read_bytes())
  assert result['state']=='failed' and 'known repository corruption' in result['error']['message']
  assert result['coverage'] is None,'corruption fabricated fresh coverage'
  assert list(s.paths['control'].glob('integrity-*/failure-*.json'))


@contextmanager
def scheduled_fixture(tmp,mp):
 from types import SimpleNamespace
 import fcntl
 root=tmp/'backup';root.mkdir()
 with scenario(root,mp,native_body=NATIVE) as s:
  source=tmp/'live-source';source.mkdir()
  config_path=root/'operator.json';config=json.loads(config_path.read_bytes())
  config.update(source=str(source),contract_version='BackupOperator/1.0',reason='bounded synthetic integrity',worker_limits={'wall_seconds':20},capture_limits={'min_free_bytes':1},max_age_seconds=3600,volume_reservation_required=True,
   integrity=dict(max_bytes=1024,max_seconds=40,max_enroll_batches=2,catalog_bytes=1024*1024,metadata_records=16,reservation_bytes=32*1024*1024))
  config['backend']['limits']=dict(min_free_bytes=1,command_seconds=5)
  save(config_path,config)
  qualification=root/'admission.json';q=json.loads(qualification.read_bytes())
  q['allocation_accounting']['supported_writers']['configuration']=_document(config_path)[0];save(qualification,q)
  for p in s.paths.values():save(p/MARKER,dict(qualification=_document(qualification)[0]))
  # Capacity is a synthetic locked reservation, not bytes allocated by this
  # fixture. Keep the owned-data ceiling at 32 MiB while allowing unrelated
  # shared-volume activity to consume the separately reserved headroom.
  record=dict(volume=root.stat().st_dev,owner='synthetic-scheduled',plannedBytes=4*1024**3,reserveBytes=1,admittedFreeBytes=__import__('shutil').disk_usage(root).free)
  os.ftruncate(s.fd,0);os.pwrite(s.fd,__import__('lattice.canonical',fromlist=['canonical_bytes']).canonical_bytes(record),0)
  state=tmp/'storage';directory=state/'reservations'/str(root.stat().st_dev);directory.mkdir(parents=True)
  os.link(root/'volume-lease',directory/'synthetic.json')
  # The actual parent is outside a guardian; the supervisor must establish it.
  mp.delenv('LATTICE_GUARDIAN_PID');mp.delenv('LATTICE_RESTORE_FOREGROUND')
  yield s,config,SimpleNamespace(STATE=state)


def test_scheduled_actual_supervised_caller(tmp_path,monkeypatch):
 from lattice.protected_integrity import scheduled
 with scheduled_fixture(tmp_path,monkeypatch) as (s,config,storage):
  result=scheduled(s.root/'operator.json',s.fd,storage)
  assert result['state']=='complete','scheduled caller did not settle'
  assert result['coverage']['oldest_verified_epoch'] is None
  homes=list(s.root.glob('integrity-caller-*'));assert len(homes)==1
  home=homes[0]
  assert json.loads((home/'supervision/result.json').read_bytes())['cause']['kind']=='command_exit'
  assert list(s.paths['control'].glob('native-*/settlement.json'))
  assert json.loads((home/'accounting.json').read_bytes())['accounting_state']=='ready'


def test_scheduled_assembly_before_dispatch(tmp_path,monkeypatch):
 from lattice.allocation_runtime import integrity_entry23
 from types import SimpleNamespace
 class AdmittedBoundary(Exception):pass
 from lattice.allocation_runtime import supervise26 as supervisor
 def run(args):
   admission_path=Path(args.accounting_identity)
   receipt=json.loads(admission_path.read_bytes())
   assert receipt['unit']=='native-integrity' and receipt['plan']['sha256']==receipt['plan_sha256']
   assert receipt['shared_catalog']['root']==str(args.cwd)
   assert args.command[2:4]==['-m','lattice.allocation_runtime.integrity_entry23']
   assert '--admission' in args.command and args.ownership_repository.is_dir()
   assert args.bytes==receipt['allocation_budget']['retained_bytes']+32*1024*1024 and args.free_floor==1
   assert supervisor.inventory.native_observer is not None
   assert supervisor.subprocess.item['fd']==s.fd
   raise AdmittedBoundary
 with scheduled_fixture(tmp_path,monkeypatch) as (s,config,storage):
  monkeypatch.setattr(supervisor,'run',run)
  with pytest.raises(AdmittedBoundary):integrity_entry23.scheduled(s.root/'operator.json',s.fd,storage)
  assert not list(s.paths['control'].glob('native-*'))


def test_scheduled_wrapper_uses_assembly():
 import ast
 wrapper=Path(__file__).resolve().parents[1]/'ops/lattice_backup.py'
 tree=ast.parse(wrapper.read_text())
 calls=[n for n in ast.walk(tree) if isinstance(n,ast.Call) and isinstance(n.func,ast.Name) and n.func.id=='scheduled']
 assert len(calls)==1 and [n.id for n in calls[0].args]==['config_path','fd','storage'],'scheduled wrapper bypasses assembly'


def test_scheduled_packaged_mechanics():
 import tomllib
 project=Path(__file__).resolve().parents[1]
 metadata=tomllib.loads((project/'pyproject.toml').read_text())
 assert 'lattice' in metadata['tool']['hatch']['build']['targets']['wheel']['packages'] and (project/'lattice/allocation_runtime/integrity_entry23.py').is_file(),'installed caller lacks mechanics payload'


def test_scheduled_insufficient_reservation_refuses_before_admission(tmp_path,monkeypatch):
 from lattice.allocation_runtime import integrity_entry23
 def refuse_dispatch(*args):pytest.fail('undersized reservation reached supervisor')
 from lattice.allocation_runtime import supervise26
 monkeypatch.setattr(supervise26,'run',refuse_dispatch)
 with scheduled_fixture(tmp_path,monkeypatch) as (s,config,storage):
  record=json.loads(os.pread(s.fd,65536,0));record['plannedBytes']=1
  raw=__import__('lattice.canonical',fromlist=['canonical_bytes']).canonical_bytes(record)
  os.ftruncate(s.fd,0);os.pwrite(s.fd,raw,0)
  with pytest.raises(__import__('lattice.snapshot_index',fromlist=['SnapshotResourceRefusal']).SnapshotResourceRefusal,match='reservation below integrity budget'):
   integrity_entry23.scheduled(s.root/'operator.json',s.fd,storage)
  assert not list(s.root.glob('integrity-caller-*'))
  assert not list(s.paths['control'].glob('native-*'))


def test_shared_measurement_restarts_invalidated_registration(tmp_path,monkeypatch):
 from lattice.allocation_runtime.shared23 import WriterSnapshotChanged
 with scenario(tmp_path,monkeypatch) as s:
  scope=tmp_path/'observed';scope.mkdir();s.cat.watch(scope,tree=True)
  original=os.scandir;calls=[];new=tmp_path/'new-owned-writer'
  def scandir(path):
   if Path(path)==scope and not calls:
    calls.append(path)
    s.cat.admit_cohort([new]);new.write_bytes(b'x'*32768)
   return original(path)
  monkeypatch.setattr(os,'scandir',scandir)
  before=time.monotonic()
  try:amount,paths=s.cat.sample()
  except WriterSnapshotChanged as error:
   raise AssertionError('invalidated registration was not remeasured') from error
  assert calls and new in paths,'invalidated registration was not remeasured'
  assert amount>=32768,'new allocation omitted after snapshot invalidation'
  assert s.cat.last['generation']==s.cat.generation
  assert s.cat.last['started_monotonic']>=before


def test_shared_measurement_invalidation_keeps_original_deadline(monkeypatch):
 from lattice.allocation_runtime import shared23
 from types import SimpleNamespace
 clock=iter([0.,7.])
 monkeypatch.setattr(shared23,'time',SimpleNamespace(monotonic=lambda:next(clock)))
 def invalidated():raise shared23.WriterSnapshotChanged('registered writer snapshot changed; retry measurement')
 obj=SimpleNamespace(_measure_named=invalidated,last=None)
 with pytest.raises(RuntimeError,match='invalidated through freshness deadline'):
  shared23.SharedCatalog.fast_named(obj)
 assert obj.last is None,'invalidated measurement published freshness'


def test_shared_measurement_does_not_retry_other_refusals():
 from lattice.allocation_runtime import shared23
 from types import SimpleNamespace
 calls=[]
 def refused():
  calls.append(1);raise OSError('descriptor observation unavailable')
 obj=SimpleNamespace(_measure_named=refused,last=None)
 with pytest.raises(OSError,match='descriptor observation unavailable'):
  shared23.SharedCatalog.fast_named(obj)
 assert calls==[1] and obj.last is None,'non-invalidation refusal retried or published'


def test_ordinary_wrapper_reaches_observed_integrity_settlement(tmp_path,monkeypatch):
 import importlib.util,sys
 from types import SimpleNamespace
 with scheduled_fixture(tmp_path,monkeypatch) as (s,config,storage):
  path=Path(__file__).resolve().parents[1]/'ops/lattice_backup.py'
  # Reservation/capture are outside this fixture's claim. Borrow the already
  # locked fixture reservation, stop at capture dispatch, and execute the
  # wrapper's integrity callback, real supervisor and public integrity intact.
  storage.__file__=__file__;storage.OPERATING_RESERVE=1
  monkeypatch.setitem(sys.modules,'storage',storage)
  spec=importlib.util.spec_from_file_location('fixture_scheduled_wrapper',path)
  wrapper=importlib.util.module_from_spec(spec);spec.loader.exec_module(wrapper)
  monkeypatch.setenv('LATTICE_DATA_DIR',config['source'])
  monkeypatch.setattr(sys,'argv',[str(path),'--data-root',config['source'],'--operator-config',str(s.root/'operator.json')])
  monkeypatch.setattr(backup_operator,'verifier_module',lambda:None)
  monkeypatch.setattr(backup_operator,'managed_controller',lambda config:SimpleNamespace(root=s.paths['worker_root']))
  monkeypatch.setattr(wrapper,'execute',lambda data,files,roots,invoke,**kwargs:invoke(s.fd))
  class CaptureBoundary(Exception):pass
  def capture(*args,**kwargs):
   result=json.loads((s.paths['control']/'scheduled-integrity.json').read_bytes())
   assert result['state']=='complete','capture dispatched before successful integrity'
   homes=list(s.root.glob('integrity-caller-*'));assert len(homes)==1
   settlement=json.loads((homes[0]/'supervision/result.json').read_bytes())
   assert settlement['complete'] and not settlement['termination_uncertain']
   assert settlement['cause']==dict(kind='command_exit',returncode=0)
   assert settlement['teardown']['remaining']==[] and settlement['teardown']['lease_free']
   records=list(s.paths['control'].glob('native-*/settlement.json'));assert records
   assert all(json.loads(p.read_bytes())['settled'] for p in records)
   assert result['coverage']['oldest_verified_epoch'] is None
   raise CaptureBoundary
  monkeypatch.setattr(backup_operator,'start',capture)
  with pytest.raises(CaptureBoundary):wrapper.main()
