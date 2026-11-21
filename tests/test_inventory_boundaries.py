"""R29 regressions. OS closure evidence is substituted, never minted here."""
from lattice.file_birth import lstat as allocation_lstat

from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import time
from types import SimpleNamespace

import pytest
from test_allocation_inventory import store, entry_world, member, begin, reader
from test_h6_source_independence import retained, write, VerifierBoundaryReached
from lattice.allocation_inventory import Inventory, encoded
from lattice.allocation_coverage import WriterCoverage, CoverageChanged
from lattice.backup_allocation import AllocationLedger, allocation, birth
from lattice.inventory_entry import Entry
from lattice.repository_operation import operation


def test_competing_registration_after_validation_cannot_enter_sample(entry_world,monkeypatch):
    w=entry_world
    with w.job(1) as ledger:
        entry=ledger.inventory_entry
        with closing(WriterCoverage(w.repo,w.control,ledger.lease)) as other:
            reached=[]; original=entry.validate_current
            def validation():
                original()
                if not reached:
                    reached.append('validated')
                    # This attempt is AFTER successful validation. No thread
                    # timing or sleep: the second SQLite connection is real.
                    with pytest.raises(sqlite3.OperationalError,match='locked'):
                        other.begin('racer','racer',(w.history/'new',),route='fixture')
            monkeypatch.setattr(entry,'validate_current',validation)
            assert ledger.sample(resources=ledger.resources)['state']=='complete'
            assert reached==['validated']
            assert other.db.execute("SELECT 1 FROM wc_writers WHERE token='racer'").fetchone() is None


def test_phase_cursor_cut_cannot_omit_absence_or_rewrite_old_pin(store,monkeypatch,tmp_path):
    s=store;a=s.control/'a';z=s.control/'z'
    n=begin(s);s.inv.page(n,[(a,member(10)),(z,member(11))],cursor='',key='original');s.inv.publish(n,complete=True)
    n=begin(s)
    with closing(AllocationLedger(s.control/'execution',roots={s.repo:'native-repository',s.control:'control'},
            excluded=(s.control/'execution',),execution='fixture',lease=s.lease,repository=s.repo)) as ledger:
        ledger.db.execute('CREATE TABLE inventory_absent(path TEXT PRIMARY KEY)')
        ledger.db.execute('INSERT INTO inventory_absent VALUES(?)',(str(a),))
        old_cursor=ledger.db.execute('SELECT max(path) FROM files').fetchone()[0]
        assert old_cursor > str(a)
        ledger.put('inventory-export-cursor',old_cursor)
        ledger.put('inventory-reconciled','yes');ledger.db.commit()
        entry=Entry.__new__(Entry)
        entry.ledger=ledger;entry.enabled=True;entry.number=n;entry.inventory=s.inv
        entry.repository=s.repo;entry.control=s.control;entry.coverage=s.wc
        entry.current_scopes=(ledger.home,);entry.closed=set();entry.check=lambda:None
        entry._barriers=lambda rows:True
        original=ledger.put;cut=[]
        def put(key,value):
            original(key,value)
            if key=='inventory-export-stage' and not cut:
                cut.append(True)
                # Independent committed reader must still see the old pair.
                with closing(sqlite3.connect((ledger.home/'ledger.sqlite3').as_uri()+'?mode=ro',uri=True)) as db:
                    assert db.execute("SELECT v FROM state WHERE k='inventory-export-stage'").fetchone() is None
                    assert db.execute("SELECT v FROM state WHERE k='inventory-export-cursor'").fetchone()==(old_cursor,)
                raise OSError('exact phase/cursor cut')
        monkeypatch.setattr(ledger,'put',put)
        # Begin exactly at the files-to-absence seam, beyond ALL ledger
        # rows, including the repository root created by the real constructor.
        assert ledger.db.execute('SELECT 1 FROM files WHERE path>? LIMIT 1',
            (old_cursor,)).fetchone() is None
        with pytest.raises(OSError,match='exact phase/cursor cut'):
            entry.promote_step()
        assert cut == [True], 'exact phase fault must execute'

        monkeypatch.setattr(ledger,'put',original)
        # Reconstruct the adapter using only committed state.
        replacement=Entry.__new__(Entry);replacement.__dict__.update(entry.__dict__)
        for _ in range(8):
            if replacement.promote_step():break
        else:pytest.fail('promotion did not finish')
        with reader(s) as db:
            assert db.execute('SELECT refs FROM inv_inodes WHERE ino=10 AND until IS NULL').fetchone()==(0,)
            totals=json.loads(db.execute('SELECT totals FROM inv_generations WHERE id=?',(n,)).fetchone()[0])
            assert totals['control']==4096
        assert s.inv.member(n,a) is None and s.inv.inode(n,(1,10,'planted-birth')) is None
        assert s.inv.member(1,a)[4]==4096 and s.inv.inode(1,(1,10,'planted-birth'))==('control',4096)


def test_257_registration_capture_resumes_exact_page_then_settles_atomically(store,monkeypatch):
    s=store
    for i in range(257):
        r=s.wc.begin('owner',f'token-{i:04}',(s.control/f'tiny-{i:04}',),route='fixture')
        s.wc.closed(r,closure_ref='independent fixture closure')
    original=s.inv.capture_step;cut=[]
    def step(n):
        done=original(n)
        if not done and not cut:
            cut.append(True);raise OSError('loss after capture page')
        return done
    monkeypatch.setattr(s.inv,'capture_step',step)
    with pytest.raises(OSError,match='loss after capture page'):begin(s)
    with reader(s) as db:
        assert db.execute('SELECT count(*) FROM inv_registrations').fetchone()==(256,)
        assert db.execute("SELECT count(*) FROM wc_writers WHERE state='closed'").fetchone()==(257,)
        assert db.execute("SELECT v FROM inv_meta WHERE k='published'").fetchone()==('0',)
    replacement=Inventory(s.wc,{'domain':'planted-v1'},overhead=lambda:None)
    n=replacement.begin((s.repo,s.control),barrier_authority=lambda rows:True)
    replacement.page(n,[(s.control/'measured',member(88))],cursor='',key='measured')
    replacement.publish(n,complete=True)
    with reader(s) as db:
        assert db.execute("SELECT count(*) FROM wc_writers WHERE state='settled'").fetchone()==(257,)
        assert db.execute('SELECT count(*) FROM wc_scopes').fetchone()==(0,)
        assert db.execute("SELECT v FROM inv_meta WHERE k='published'").fetchone()==('1',)


def test_entry_adopts_257_tiny_registrations_in_one_qualified_root(entry_world):
    w=entry_world
    with operation(w.repo) as lease,closing(WriterCoverage(w.repo,w.control,lease)) as wc:
        for i in range(257):
            path=w.history/f'tiny-{i:04}';path.write_bytes(b'x')
            wc.begin('owner',f'old-{i:04}',(path,),route='native.command.atomic')
    with w.job(1) as ledger:
        assert ledger.get('inventory-promotion')=='published'
        with closing(sqlite3.connect(ledger.inventory_entry.coverage.path.as_uri()+'?mode=ro',uri=True)) as db:
            assert db.execute("SELECT count(*) FROM wc_writers WHERE token LIKE 'old-%' AND state='settled'").fetchone()==(257,)


def install_pin(a):
    """Seed original admitted state; actual H6 entry must reconstruct it."""
    from lattice import installed_accounting as installed
    from lattice.native_settlement import canonical,digest,source
    document=json.loads(a.qualification.read_bytes())
    document['allocation_accounting']['inventory']={'contract_version':'LatticeAllocationInventory/1.0',
        'mutation_boundary':'all-supported-writers-before-effect'}
    write(a.qualification,document);a.reference=source(a.qualification)[0]
    write(a.attempt/'finalizer-intent.json',dict(request=a.request_ref,attempt_id=a.aid,qualification=a.reference))
    with operation(a.repo) as lease,closing(WriterCoverage(a.repo,a.control,lease,outputs=(a.jobs,))) as wc:
        binding=dict(contract='LatticeAllocationInventory/1.0',policy=1,
            domain={k:v for k,v in a.domain.items() if k in ('repository','repository_identity','control','control_identity')},
            source=digest(canonical(document['allocation_accounting']['sources'])),coverage_epoch=wc._get('epoch'))
        inv=Inventory(wc,binding,overhead=lambda:None)
        n=inv.begin((a.repo,a.control),barrier_authority=lambda rows:True)
        info=allocation_lstat(a.payload);identity=(info.st_dev,info.st_ino,birth(info))
        with closing(sqlite3.connect(a.ledger_home/'ledger.sqlite3')) as db:
            base=db.execute('SELECT base FROM files WHERE path=?',(str(a.payload),)).fetchone()[0]
        closed=a.control/'certified-history';closed.mkdir()
        c=allocation_lstat(closed)
        inv.page(n,[(a.payload,('control',*identity,base,'file','[]',0,0)),
            (closed,('control',c.st_dev,c.st_ino,birth(c),allocation(c),'directory','[]',0,0))],cursor='',key='original')
        inv.publish(n,complete=True)
        with closing(sqlite3.connect(a.ledger_home/'ledger.sqlite3')) as db:
            for k,v in {'inventory-pin':str(n),'inventory-parent':'0','inventory-promotion':'published',
                    'inventory-dirty':'[]','inventory-self-base':'0'}.items():
                db.execute('INSERT OR REPLACE INTO state VALUES(?,?)',(k,v))
            db.execute('DELETE FROM files WHERE path=?',(str(a.payload),))
            db.commit()
    return identity,base,closed


@pytest.mark.parametrize('reopened',[False,True])
def test_actual_h6_restores_original_pin_credit_and_reopening_guard(retained,monkeypatch,reopened):
    a=retained;identity,base,closed=install_pin(a)
    from lattice import recovered_quiescence as recovery,launchd_closure as closure
    from lattice.backup_finalization import recovery_dependencies
    from lattice.native_settlement import source
    # C8 source independence remains exercised by the actual entry.
    a.src.rename(a.tmp_path/'source-offline');reached=[]
    if reopened:
        with operation(a.repo) as lease,closing(WriterCoverage(a.repo,a.control,lease,outputs=(a.jobs,))) as wc:
            wc.begin('late','late',(closed/'new',),route='fixture')
    def observe(provider,binding,ownership):
        reached.append('provider')
        return dict(contract_version=recovery.CONTRACT,binding_sha256=recovery.digest(recovery.canonical(binding)),
            ownership=ownership,qualification=a.reference,started_monotonic=time.monotonic(),finished_monotonic=time.monotonic(),
            writer_coverage='complete',descriptor_coverage='complete',unknown_holders=[],remaining_writers=[],
            closed_registrations=[k for k,_ in binding['registrations']],closed_scopes=recovery._scopes(binding),current_rss_bytes=123)
    def verify(verifier,evidence,binding,ownership):
        reached.append('verifier');raise VerifierBoundaryReached('synthetic observer boundary; no OS acceptance')
    monkeypatch.setattr(closure.LaunchdClosureProvider,'observe',observe)
    monkeypatch.setattr(closure.DarwinClosureVerifier,'verify',verify)
    with recovery.worker_ownership(a.jobs/'worker.lock') as owner,operation(a.repo) as lease:
        with pytest.raises(CoverageChanged if reopened else VerifierBoundaryReached):
            recovery.recover_before_dispatch(a.home,a.request,owner,lease,dependencies=recovery_dependencies(a.home,a.reference))
    with closing(sqlite3.connect((a.ledger_home/'ledger.sqlite3').as_uri()+'?mode=ro',uri=True)) as db:
        assert db.execute("SELECT v FROM state WHERE k='inventory-pin'").fetchone()==('1',)
        assert db.execute("SELECT v FROM state WHERE k='baseline'").fetchone()==(a.baseline,)
        if not reopened:
            assert db.execute('SELECT base FROM files WHERE path=?',(str(a.payload),)).fetchone()==(base,)
        assert db.execute('SELECT v FROM state WHERE k=?',(a.key,)).fetchone() is not None
    assert reached==([] if reopened else ['provider','verifier'])
    assert not (a.home/'recovered-quiescence-ack.json').exists()


def test_real_qualifier_lineage_cost_and_atomic_child_authority(retained,monkeypatch):
    a=retained
    from lattice import installed_accounting as installed, recovered_quiescence as recovery,finalization_tail
    from lattice.native_settlement import source,canonical,digest
    old=a.jobs/'older';old.mkdir()
    native=a.control/'completed-native';native.mkdir()
    old_request=dict(a.request,job_id='1'*32)
    write(old/'request.json',old_request)
    write(old/'quiescence-recovery.json',{'binding':{'predecessor':{'attempt_id':a.aid},'registrations':[],
        'execution':'capture-old','baseline':'original'}})
    write(old/'recovered-quiescence-ack.json',{'fixture':'independent closure boundary'})
    # Actual command_history hash chain, including the lineage tip. H6's
    # remaining-registration list is empty and cannot supply this native root.
    natives=[native,a.control/'native-two',a.control/'native-three']
    for root in natives[1:]:root.mkdir()
    tip=dict(attempt=a.aid,count=0,head=None);records=[]
    with closing(sqlite3.connect(a.ledger_home/'ledger.sqlite3')) as db:
        for i,root in enumerate(natives):
            command=dict(registration_id=f'command-{i}',attempt_id=a.aid,execution='capture-old',baseline='original',
                home=str(root),scopes=[str(root)])
            record=json.dumps(dict(command=command,previous=tip),sort_keys=True,separators=(',',':'))
            records.append(record)
            db.execute('INSERT INTO command_history VALUES(?,?,?)',(f'command-{i}',a.aid,record))
            tip=dict(attempt=a.aid,count=i+1,head=digest(record.encode()))
        db.execute('INSERT OR REPLACE INTO state VALUES(?,?)',('command-lineage:'+a.aid,json.dumps(tip)))
        db.commit()
    closure=dict(request=source(old/'request.json')[0],recovered=source(old/'recovered-quiescence-ack.json')[0],
        finalizer_attempt=a.aid,tail_identity=[101,202])
    # Substitute OS/finalizer closure facts only; use the real installed
    # constructor, ownership checks, authority resolver and lineage validator.
    monkeypatch.setattr(finalization_tail,'completed',lambda *args:dict(result={},arena_identity=[101,202]))
    monkeypatch.setattr(recovery,'_validate_intent',lambda *args:a.ledger_home)
    monkeypatch.setattr(recovery,'_read_state',lambda *args:b'retained independently closed fixture')
    monkeypatch.setattr(recovery,'_recover_ack',lambda *args,**kwargs:None)
    document=json.loads(a.qualification.read_bytes())
    document['allocation_accounting']['closed_scopes']=[dict(scope=str(root),home=str(old),attempt_id=a.aid,closure=closure) for root in natives]
    write(a.qualification,document);reference=source(a.qualification)[0]
    write(a.attempt/'finalizer-intent.json',dict(request=a.request_ref,attempt_id=a.aid,qualification=reference))
    with recovery.worker_ownership(a.jobs/'worker.lock') as owner,operation(a.repo) as lease:
        with closing(AllocationLedger(a.ledger_home,roots=a.roots,excluded=(a.ledger_home,),volatile_roots=(a.home,),
                execution='capture-'+a.job,lease=lease,repository=a.repo,persistent_journal=True)) as ledger:
            qualifier=installed.InstalledQualifier(ledger,a.request,a.attempt,owner.fd,role='finalizer')
            qualifier.retirement=SimpleNamespace(_barriers=lambda scope:[])
            counts=dict(reads=0,hashes=0);original_connect=sqlite3.connect;original_digest=installed.digest
            def connect(*args,**kwargs):
                db=original_connect(*args,**kwargs)
                if str(args[0]).startswith((a.ledger_home/'ledger.sqlite3').as_uri()):
                    def row(cursor,values):
                        if [d[0] for d in cursor.description]==['id','record']:
                            counts['reads']+=1
                        return values
                    db.row_factory=row
                return db
            def hashing(value):
                if value in [r.encode() for r in records]:counts['hashes']+=1
                return original_digest(value)
            monkeypatch.setattr(sqlite3,'connect',connect)
            monkeypatch.setattr(installed,'digest',hashing)
            for root in natives:
                binding=qualifier.closed_scope(root/'command.json',lease)
                assert binding['scope']==str(root) and qualifier.validate(binding,lease)
            assert counts==dict(reads=3,hashes=3), 'one chain validation across distinct command roots'
            (a.tmp_path/'lineage-cost.json').write_text(json.dumps(counts))
            with pytest.raises(CoverageChanged,match='unclassified legacy'):
                qualifier.closed_scope(a.control/'unknown'/'command.json',lease)
            with closing(sqlite3.connect(a.ledger_home/'ledger.sqlite3')) as db:
                db.execute('UPDATE command_history SET record=? WHERE id=?',(records[0]+' ','command-0'));db.commit()
            with pytest.raises(CoverageChanged,match='lineage'):
                qualifier.closed_scope(native/'command.json',lease)
            qualifier.close_readers()


def test_registration_inserted_behind_cursor_refuses_without_clearing(store,monkeypatch):
    s=store
    for i in range(257):
        reg=s.wc.begin('owner',f'token-{i:04}',(s.control/f'tiny-{i:04}',),route='fixture')
        s.wc.closed(reg,closure_ref='independent fixture closure')
    original=s.inv.capture_step;reached=[]
    def step(n):
        done=original(n)
        if not done and not reached:
            reached.append(n);raise OSError('saved first registration page')
        return done
    monkeypatch.setattr(s.inv,'capture_step',step)
    with pytest.raises(OSError,match='saved first registration page'):begin(s)
    n=reached[0]
    with reader(s) as db:
        cursor=db.execute('SELECT v FROM inv_meta WHERE k=?',('capture:'+str(n),)).fetchone()[0]
        assert cursor=='token-0255'
        assert db.execute('SELECT count(*) FROM inv_registrations').fetchone()==(256,)
    with closing(WriterCoverage(s.repo,s.control,s.lease)) as other:
        late=other.begin('late','aaa-behind',(s.control/'behind',),route='fixture')
        assert late.token<cursor
    replacement=Inventory(s.wc,{'domain':'planted-v1'},overhead=lambda:None)
    with pytest.raises(CoverageChanged,match='revision/overlap'):
        replacement.begin((s.repo,s.control),barrier_authority=lambda rows:True)
    with reader(s) as db:
        assert db.execute("SELECT v FROM inv_meta WHERE k='published'").fetchone()==('0',)
        assert db.execute("SELECT state FROM wc_writers WHERE token='aaa-behind'").fetchone()==('active',)
        assert db.execute("SELECT count(*) FROM wc_writers WHERE state='closed'").fetchone()==(257,)
        assert db.execute('SELECT count(*) FROM inv_registrations').fetchone()==(256,)
        assert db.execute('SELECT v FROM inv_meta WHERE k=?',('capture:'+str(n),)).fetchone()==(cursor,)


def test_actual_h6_competing_registration_inside_verifier_after_measurement(retained,monkeypatch):
    a=retained;identity,base,closed=install_pin(a)
    from lattice import recovered_quiescence as recovery,launchd_closure as closure
    from lattice.backup_finalization import recovery_dependencies
    reached=[];measured=[];original=AllocationLedger._sample_membership
    def membership(ledger,*args,**kwargs):
        result=original(ledger,*args,**kwargs);measured.append(True);return result
    monkeypatch.setattr(AllocationLedger,'_sample_membership',membership)
    def observe(provider,binding,ownership):
        reached.append('provider')
        return dict(contract_version=recovery.CONTRACT,binding_sha256=recovery.digest(recovery.canonical(binding)),
            ownership=ownership,qualification=a.reference,started_monotonic=time.monotonic(),finished_monotonic=time.monotonic(),
            writer_coverage='complete',descriptor_coverage='complete',unknown_holders=[],remaining_writers=[],
            closed_registrations=[k for k,_ in binding['registrations']],closed_scopes=recovery._scopes(binding),current_rss_bytes=123)
    def verify(verifier,evidence,binding,ownership):
        assert measured, 'actual H6 membership measurement precedes verifier'
        reached.append('verifier')
        with pytest.raises(sqlite3.OperationalError,match='locked'):
            other.begin('racer','inside-verifier',(closed/'new',),route='fixture')
        assert other.db.execute("SELECT 1 FROM wc_writers WHERE token='inside-verifier'").fetchone() is None
        reached.append('refused-before-effects')
        raise VerifierBoundaryReached('stop after real competing registration; no closure acceptance')
    monkeypatch.setattr(closure.LaunchdClosureProvider,'observe',observe)
    monkeypatch.setattr(closure.DarwinClosureVerifier,'verify',verify)
    with recovery.worker_ownership(a.jobs/'worker.lock') as owner,operation(a.repo) as lease:
        with closing(WriterCoverage(a.repo,a.control,lease,outputs=(a.jobs,))) as other:
            with pytest.raises(VerifierBoundaryReached):
                recovery.recover_before_dispatch(a.home,a.request,owner,lease,dependencies=recovery_dependencies(a.home,a.reference))
    assert reached==['provider','verifier','refused-before-effects']
    assert not (a.home/'recovered-quiescence-ack.json').exists()
