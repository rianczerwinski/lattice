"""Actual allocation and copy boundaries; immutable native input is synthetic."""
from contextlib import closing
import json
from pathlib import Path
import pytest
from protected_recovery_checks import scenario,construct
from lattice.protected_recovery import recovery_scope,temporary_directory
from lattice.canonical import canonical_bytes
from lattice.snapshot_repository import BatchManifest,sha,atomic
from lattice.snapshot_index import SnapshotIndex,JobResources
from lattice.snapshot_verification import validation_spool,ValidationLimits
from lattice.verifier_workspace import VerifierWorkspace
from lattice.repository_checkpoint import Checkpoints

NATIVE='''
import json,sys,os,hashlib
from pathlib import Path
args=sys.argv[6:];locks=Path(sys.argv[2])/'locks'
lock=locks/('synthetic-'+str(os.getpid()));lock.write_text('bounded native lock')
try:
 if args==['cat','config']:print(json.dumps(dict(id='a'*64)))
 elif args[0]=='dump':
  assert args[2]=='/member'
  sys.stdout.write('tiny payload')
 elif args[0]=='restore':
  target=Path(args[3]);data=b'tiny payload'
  (target/'member').write_bytes(data)
  (target/'batch.json').write_text(json.dumps(dict(contract_version='LatticeRepositoryBatch/1.0',repository_id='a'*64,files=dict(member=dict(sha256=hashlib.sha256(data).hexdigest(),byte_count=len(data)))),sort_keys=True,separators=(',',':')))
 else:raise AssertionError('unexpected synthetic native command')
finally:lock.unlink()
'''


def test_real_materialization_seams(tmp_path,monkeypatch):
    from lattice import repository_verification as verification
    with scenario(tmp_path/'owned',monkeypatch,external=True,native_body=NATIVE) as s:
        with recovery_scope(s.cat,s.monitor,**s.spec) as coverage:
            s.cat.watch(Path(s.request['raw_root']),tree=True)
            s.cat.watch(coverage.operation,tree=True)
            s.cat.admit_cohort([s.paths['control']/'repository.lock'])
            import fcntl,os
            excluded=os.open(s.paths['repository'],os.O_RDONLY|os.O_DIRECTORY)
            fcntl.flock(excluded,fcntl.LOCK_EX|fcntl.LOCK_NB)
            try:
                repo=construct(s)
            finally:os.close(excluded)
            original_open=Path.open
            def admitted_open(path,mode='r',*args,**kwargs):
                if any(flag in mode for flag in ('w','x','a')) and path.is_relative_to(s.paths['control']):
                    try:s.cat.register(path)
                    except OSError as error:raise AssertionError('control write not admitted before open: '+str(path)) from error
                return original_open(path,mode,*args,**kwargs)
            monkeypatch.setattr(Path,'open',admitted_open)
            atomic(s.paths['control']/'bounded-result.json',dict(test='exact temporary'))
            original_mkdir=Path.mkdir
            def admitted_mkdir(path,*args,**kwargs):
                if path.parent==s.paths['control'] and path.name.startswith(('readback-','verification-','lattice-')):
                    assert s.cat.get('watch:'+str(path)) is not None,'temporary tree not admitted before mkdir'
                return original_mkdir(path,*args,**kwargs)
            monkeypatch.setattr(Path,'mkdir',admitted_mkdir)
            manifest=dict(contract_version='LatticeRepositoryBatch/1.0',repository_id='a'*64,files=dict(member=dict(sha256=sha(b'tiny payload'),byte_count=12)))
            target,_=repo.read_batch('b'*64,manifest=BatchManifest('b'*64,canonical_bytes(manifest)))
            assert (target/'member').read_bytes()==b'tiny payload'
            temp_root=s.cat.root/'restore-temp';s.cat.watch(temp_root,tree=True);temp_root.mkdir()
            with JobResources(directory=temp_root,max_spool_bytes=1024*1024).activate():
                with SnapshotIndex() as index:assert index is not None
                with VerifierWorkspace(repo,verification.__file__,dict(recovery=True),1024*1024,recovery=True) as work:
                    with closing(work.database()) as db:db.execute('CREATE TABLE tiny(value)')
                    assert work.home.exists() and work.path.exists()
                with temporary_directory(prefix='lattice-independent-v5-',dir=s.paths['control']) as temp:
                    with closing(validation_spool(Path(temp)/'spool.sqlite3',ValidationLimits(spool_bytes=1024*1024))) as db:
                        db.execute('CREATE TABLE tiny(value)');db.commit()
                    assert (Path(temp)/'spool.sqlite3').stat().st_size>0
            store=Checkpoints(repo)
            body=dict(namespace='synthetic',semantic_qualification={})
            monkeypatch.setattr(store,'load',lambda snapshot:body)
            monkeypatch.setattr(store,'entries',lambda namespace:iter([dict(path='member',snapshot='b'*64,member='member',sha256=sha(b'tiny payload'),byte_count=12)]))
            original=repo.dump
            def dump(snapshot,member,**kwargs):
                if member=='checkpoint.json':
                    path=coverage.operation/'fixture-checkpoint.json';path.parent.mkdir(exist_ok=True);atomic(path,body);return path
                return original(snapshot,member,**kwargs)
            monkeypatch.setattr(repo,'dump',dump)
            monkeypatch.setattr(verification,'verify_namespace',lambda *a,**k:dict(repository_integrity=dict(state='healthy')))
            store.restore('b'*64,Path(s.request['raw_root']))
            assert (Path(s.request['raw_root'])/'member').read_bytes()==b'tiny payload','supported materializer failed exact publication'
            store.close()
            locks=s.paths['repository']/'locks'
            before,_=s.cat.sample()
            retained=locks/'independent-competitor';retained.write_bytes(b'x'*8192)
            total,_=s.cat.sample()
            assert total-before>=retained.stat().st_blocks*512,'external lock allocation not charged'
            assert s.cat.get('watch:'+str(locks)) is not None,'external locks omitted'
            assert s.cat.get('watch:'+str(s.paths['control'])) is None,'broad control exemption'
            with pytest.raises(OSError,match='outside admitted'):
                coverage.begin('x','x',(s.paths['control'].parent/'foreign',),route='repository.atomic')


@pytest.mark.parametrize('route',['repository.atomic','sqlite.family-open'])
def test_unadmitted_or_stale_materialization_refuses(tmp_path,monkeypatch,route):
    from lattice.allocation_retirement import before_effect
    with scenario(tmp_path,monkeypatch) as s:
        path=s.paths['control']/'forbidden.sqlite3'
        with pytest.raises(OSError,match='unmediated'):before_effect((path,),route)
        assert not path.exists()
        with recovery_scope(s.cat,s.monitor,**s.spec):
            moved=s.paths['control'].with_name('old-control');s.paths['control'].rename(moved);s.paths['control'].mkdir()
            with pytest.raises(OSError,match='identity changed'):before_effect((path,),route)
            assert not path.exists()


def test_seed_exact_external_locks(tmp_path,monkeypatch):
    from accounting22 import Inventory
    from assembly23 import seed_recovery_catalog,InheritedOwnership
    from lattice.restore_custody import inherited
    with scenario(tmp_path/'owned',monkeypatch,external=True,native_body=NATIVE) as s:
        inventory=Inventory(s.root,s.cat.index);inventory.sample()
        catalog=seed_recovery_catalog(inventory,s.root/'other-admission.json',InheritedOwnership(s.root,inherited(required=True),inherited),s.request_path)
        try:
            assert catalog.lock_roots==(s.paths['repository']/'locks',)
            assert catalog.spec()['lock_roots']==[str(s.paths['repository']/'locks')]
            assert catalog.get('watch:'+str(s.paths['repository']/'locks')) is not None
            with pytest.raises(OSError,match='outside allocation'):
                catalog.domain(s.paths['repository']/'data')
        finally:catalog.close()


def test_external_concurrent_recovery(tmp_path,monkeypatch):
    import protected_recovery_checks as original
    base=original.scenario
    monkeypatch.setattr(original,'scenario',lambda root,mp,required=1:base(root,mp,required=required,external=True))
    original.test_two_recoveries_with_existing_repository_exclusion(tmp_path,monkeypatch)
