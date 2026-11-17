"""R51 assembly: actual catalog producer, active monitor and native Completion.

Native repository bytes are a tiny executable fixture. No backend/service runs.
"""
from contextlib import contextmanager
import json,os,time
from pathlib import Path
import pytest
from protected_recovery_checks import scenario as base_scenario
from lattice.production_writer_boundary import _document
from lattice.snapshot_index import JobResources
from lattice.restore_custody import inherited
from accounting22 import Inventory
from assembly23 import InheritedOwnership,resource_admission
from shared23 import SharedMonitor
from lifecycle23 import wire_monitor
from writer22 import atomic_json

@contextmanager
def assembled(root,mp,*,completion=True,**kwargs):
    with base_scenario(root,mp,**kwargs) as s:
        private=root/'ownership';private.mkdir()
        import fcntl
        fd=os.open(private,os.O_RDONLY|os.O_DIRECTORY)
        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        inventory=Inventory(root,s.cat.index);inventory.sample()
        plan_path=Path(s.spec['authority']['plan']['ref'])
        admission_path=root/'assembled-admission.json'
        catalog=resource_admission(inventory,admission_path,
            InheritedOwnership(root,inherited(required=True),inherited),plan_path,
            dict(unit='native-restore',monitored_ceiling=8*1024*1024))
        try:
            # Independent expected root is the request's configured repository,
            # never a value returned by the producer under test.
            expected=s.paths['repository']/'locks'
            assert catalog.lock_roots==(expected,), 'producer sealed admission without recovery lock coverage'
            receipt=json.loads(admission_path.read_bytes())
            assert receipt['shared_catalog']['lock_roots']==[str(expected)]
            s.cat=catalog
            s.spec['authority']['admission']=_document(admission_path)[0]
            job=JobResources(directory=root/'restore-temp',max_spool_bytes=8*1024*1024,deadline=time.monotonic()+35)
            monitor=SharedMonitor(job,[root],root/'assembled-accounting.json',str(admission_path),atomic_json,inventory=catalog)
            wire_monitor(monitor,catalog,inherited_fds=(s.fd,fd))
            # Use the real bounded native descriptor observer in the sampler.
            from ledger23 import native_unlinked
            descriptor_home=root/'parent-descriptors'
            catalog.watch(descriptor_home,tree=True);descriptor_home.mkdir()
            catalog.native_observer=lambda pgid,home:native_unlinked(pgid,descriptor_home)
            s.monitor=monitor
            with job.activate(),monitor.active():
                from lattice.backup_allocation import current
                assert current() is monitor, 'actual monitor observer missing'
                assert getattr(current(),'db',None) is catalog.db, 'canonical observer missing shared catalog adapter'
                yield s
            assert monitor.charge is not None and monitor.charge>0
            assert not monitor.thread.is_alive()
            assert not list(catalog.db.execute("SELECT k FROM state WHERE k LIKE 'native:%'")), 'native Completion missing'
            if completion:
                assert list(s.paths['control'].glob('native-*/settlement.json')), 'native Completion evidence absent'
            assert json.loads((root/'assembled-accounting.json').read_bytes())['accounting_state']=='ready'
        finally:
            catalog.close();os.close(fd)


def test_actual_assembled_materialization(tmp_path,monkeypatch):
    import recovery_materialization_checks as materialization
    monkeypatch.setattr(materialization,'scenario',assembled)
    materialization.test_real_materialization_seams(tmp_path,monkeypatch)


def test_uncommitted_sqlite_refuses(tmp_path,monkeypatch):
    from lattice.installed_accounting import preopen_family,sqlite_family
    from recovery_materialization_checks import NATIVE
    with assembled(tmp_path/'owned',monkeypatch,completion=False,external=True,native_body=NATIVE) as s:
        with pytest.raises(RuntimeError,match='not in committed cohort'):
            preopen_family(s.monitor,sqlite_family(s.paths['control']/'unadmitted.sqlite3'))
        assert not (s.paths['control']/'unadmitted.sqlite3').exists()
        with pytest.raises(RuntimeError,match='uncovered allocating path'):
            (s.paths['repository']/'forbidden-data').write_bytes(b'x')
        assert not (s.paths['repository']/'forbidden-data').exists()



@pytest.mark.parametrize('action',['native-restore','native-verify','native-continue'])
def test_each_action_seeded_before_seal(tmp_path,monkeypatch,action):
    from protected_recovery_checks import save
    with base_scenario(tmp_path/'owned',monkeypatch,external=True) as s:
        plan_path=Path(s.spec['authority']['plan']['ref'])
        plan=json.loads(plan_path.read_bytes());plan['action']=action;save(plan_path,plan)
        inventory=Inventory(s.root,s.cat.index);inventory.sample()
        path=s.root/'other-admission.json'
        catalog=resource_admission(inventory,path,InheritedOwnership(s.root,inherited(required=True),inherited),plan_path,
            dict(unit=action,monitored_ceiling=65536))
        try:
            result=json.loads(path.read_bytes())
            assert result['unit']==action
            assert result['shared_catalog']['lock_roots']==[str(s.paths['repository']/'locks')]
            assert catalog.get('watch:'+str(s.paths['repository']/'locks')) is not None
        finally:catalog.close()


def test_stale_request_refuses_before_catalog_or_seal(tmp_path,monkeypatch):
    with base_scenario(tmp_path/'owned',monkeypatch,external=True) as s:
        plan_path=Path(s.spec['authority']['plan']['ref'])
        s.request_path.write_bytes(s.request_path.read_bytes()+b' ')
        inventory=Inventory(s.root,s.cat.index);inventory.sample()
        path=s.root/'stale-admission.json'
        with pytest.raises(RuntimeError,match='request changed before catalog seed'):
            resource_admission(inventory,path,InheritedOwnership(s.root,inherited(required=True),inherited),plan_path,
                dict(unit='native-restore',monitored_ceiling=65536))
        assert not path.exists()
        assert not (s.root/'catalog-stale-admission').exists()


def test_exact_external_audit(tmp_path,monkeypatch):
    from recovery_materialization_checks import NATIVE
    with assembled(tmp_path/'owned',monkeypatch,completion=False,external=True,native_body=NATIVE) as s:
        path=s.paths['repository']/'locks'/'bounded-python-lock'
        before,_=s.cat.sample()
        try:path.write_bytes(b'x'*8192)
        except RuntimeError as error:
            pytest.fail('catalog-admitted external lock refused before write: '+str(error))
        after,_=s.cat.sample()
        assert after-before>=max(path.stat().st_size,path.stat().st_blocks*512), 'admitted external lock allocation missing'
