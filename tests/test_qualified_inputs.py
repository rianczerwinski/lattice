"""Exact qualification oracle: planted bytes/identity, bounded local resources."""
import os
from pathlib import Path
import resource
import socket
import sqlite3
import time

import pytest

from lattice.migration_permit import PreparationDeferred, PreparationLimits, MigrationPermit
from ops import install


def prepared(tmp_path, **limits):
    root = tmp_path/'inputs'
    root.mkdir()
    path = root/'payload'
    path.write_bytes(b'original')
    inputs = install.QualifiedInputs(limits=PreparationLimits(**limits),home=tmp_path/'evidence')
    inputs.tree(root)
    return inputs,root,path


@pytest.mark.parametrize('count',[300,1000])
def test_constant_descriptors(tmp_path,count,record_property):
    root=tmp_path/'tree';root.mkdir()
    for n in range(count):
        (root/str(n)).write_bytes(b'exact bytes')
    original=resource.getrlimit(resource.RLIMIT_NOFILE)
    # Never raise a process limit. Restore only the original after this check.
    resource.setrlimit(resource.RLIMIT_NOFILE,(min(256,original[0]),original[1]))
    inputs=install.QualifiedInputs(limits=PreparationLimits(),home=tmp_path/'proof')
    peak=0
    real_tick=inputs.tick
    def tick():
        nonlocal peak
        real_tick()
        peak=max(peak,len(os.listdir('/dev/fd')))
    inputs.tick=tick
    try:
        inputs.tree(root);inputs.verify()
        record_property('peak_descriptors',peak)
        record_property('verification_seconds',inputs.last_verification_seconds)
        record_property('spool_bytes',inputs.path.stat().st_size)
        record_property('rss_process_peak',resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
        assert peak<64
        assert resource.getrlimit(resource.RLIMIT_NOFILE)[0]==min(256,original[0])
        assert inputs.db.execute('SELECT count(*) FROM baseline').fetchone()[0]==count+1
    finally:
        inputs.close()
        resource.setrlimit(resource.RLIMIT_NOFILE,original)


@pytest.mark.parametrize('change',['bytes','add','remove','empty-directory','replace','leaf-link','ancestor-link','execute'])
def test_exact_drift_refused(tmp_path,change):
    inputs,root,path=prepared(tmp_path)
    before=path.stat()
    if change=='bytes':
        path.write_bytes(b'changed!');os.utime(path,ns=(before.st_atime_ns,before.st_mtime_ns))
    elif change=='add': (root/'late').write_bytes(b'x')
    elif change=='remove': path.rename(tmp_path/'retained-payload')
    elif change=='empty-directory': (root/'late').mkdir()
    elif change=='replace':
        replacement=tmp_path/'replacement';replacement.write_bytes(path.read_bytes());replacement.replace(path)
    elif change=='leaf-link':
        path.rename(tmp_path/'retained-payload');path.symlink_to(tmp_path/'retained-payload')
    elif change=='ancestor-link':
        root.rename(tmp_path/'retained-root');root.symlink_to(tmp_path/'retained-root',target_is_directory=True)
    else: path.chmod(path.stat().st_mode^0o100)
    with pytest.raises(install.RollbackSnapshotStale): inputs.verify()
    assert inputs.closed and inputs.path.exists()
    with sqlite3.connect(inputs.path) as db:
        assert db.execute('SELECT sha FROM baseline WHERE kind="file"').fetchone()[0]==__import__('hashlib').sha256(b'original').hexdigest()


@pytest.mark.parametrize('change',['touch','read','restored-bytes','irrelevant-mode','sibling'])
def test_equivalent_current_bytes_accepted(tmp_path,change):
    inputs,root,path=prepared(tmp_path)
    try:
        if change=='touch': os.utime(path,None)
        elif change=='read': path.read_bytes()
        elif change=='restored-bytes': path.write_bytes(b'changed!');path.write_bytes(b'original')
        elif change=='irrelevant-mode': path.chmod(path.stat().st_mode^0o020)
        else: (tmp_path/'unrelated').write_bytes(b'unrelated')
        inputs.verify()
    finally: inputs.close()


@pytest.mark.parametrize('where',['leaf','ancestor'])
def test_lexical_symlink_refused_at_capture(tmp_path,where):
    root=tmp_path/'real';root.mkdir();(root/'file').write_bytes(b'x')
    alias=tmp_path/'alias';alias.symlink_to(root if where=='ancestor' else root/'file')
    inputs=install.QualifiedInputs(limits=PreparationLimits(),home=tmp_path/'proof')
    with pytest.raises(install.RollbackSnapshotStale):
        inputs.file(alias/'file' if where=='ancestor' else alias)
    assert inputs.closed


@pytest.mark.parametrize('kind',['count','spool','deadline','cancel'])
def test_bounded_refusal_closes_and_retains(tmp_path,kind):
    limits={'qualified_entries':1} if kind=='count' else {}
    inputs,root,path=(None,None,None)
    if kind=='count':
        with pytest.raises(PreparationDeferred): prepared(tmp_path,**limits)
        return
    inputs,root,path=prepared(tmp_path)
    if kind=='spool':
        extra=tmp_path/'other-spool';extra.write_bytes(b'x'*8192)
        inputs.budget.add(extra)
        object.__setattr__(inputs.limits,'spool_bytes',4096)
    elif kind=='cancel': inputs.cancelled=lambda:True
    with pytest.raises(PreparationDeferred):
        inputs.verify(deadline=time.monotonic()-1 if kind=='deadline' else None)
    assert inputs.closed and inputs.path.exists()


def test_expired_child_cannot_accept_late_approval(tmp_path):
    parent,child=socket.socketpair()
    permit=MigrationPermit(child.fileno(),deadline=time.monotonic()-1)
    parent.sendall(b'{"approved":true}\n')
    try:
        with pytest.raises(OSError,match='deadline'):
            permit.consume(tmp_path,current_schema=16,target_schema=17)
    finally: parent.close();child.close()

# Reuse the exact existing 1000-file assertion, supplying the scheduler inputs
# introduced by the intervening publication unit; do not bypass that mechanism.
from test_maintenance_token import baseline, private_installer_routes


def test_existing_1000_legacy_assertion(baseline,monkeypatch,tmp_path):
    import json
    from test_maintenance_token import test_legacy_manifest_reads_finish_online
    config,_store,_project,_snapshot,target=baseline
    test_legacy_manifest_reads_finish_online(baseline,monkeypatch,1000)

from test_migration_permit import candidate, setup, permit_for


@pytest.mark.parametrize('which',['candidate','snapshot','configuration'])
def test_actual_parent_authorization_rehashes_same_size_restored_mtime(setup,tmp_path,which):
    env,target=setup
    permit=permit_for(env,target,tmp_path)
    control=tmp_path/'selected-configuration.json';control.write_bytes(b'original')
    permit.inputs.file(control)
    path={'candidate':target/'package/lattice/store.py','snapshot':permit.snapshot/'snapshot.json','configuration':control}[which]
    before=path.stat();raw=path.read_bytes()
    path.write_bytes(bytes([raw[0]^1])+raw[1:]);os.utime(path,ns=(before.st_atime_ns,before.st_mtime_ns))
    from lattice.store import SCHEMA_VERSION
    request=dict(contract='LatticeMigrationReuse/1.0',root=str(env['config'].data_root.resolve()),current_schema=SCHEMA_VERSION,target_schema=SCHEMA_VERSION,module=str(target/'package/lattice/store.py'),pid=os.getpid())
    try:
        with install.snapshot_maintenance_exclusion() as lease:
            permit.bind_lease(lease)
            with pytest.raises(install.RollbackSnapshotStale): permit.authorize(request)
            assert not permit.used
    finally:
        permit.identity.close();permit.inputs.close()


# Resource unit: real SQLite failures and real sockets; simulated monotonic time
# establishes protocol boundaries, not elapsed production migration performance.
from contextlib import closing
import json
import threading
from lattice import migration_permit as mp


def test_resource_sqlite_full_is_deferred(tmp_path):
    with pytest.raises(PreparationDeferred, match='SQLite resource') as caught:
        install.QualifiedInputs(limits=PreparationLimits(spool_bytes=4096), home=tmp_path/'full')
    assert isinstance(caught.value.__cause__, sqlite3.Error)
    assert caught.value.__cause__.sqlite_errorcode == sqlite3.SQLITE_FULL


def test_sqlite_progress_budget_interrupt_is_deferred(tmp_path):
    inputs,root,path=prepared(tmp_path)
    inputs.cancelled=lambda: True
    # Exercise SQLite's callback rather than a Python preflight tick.
    with pytest.raises(sqlite3.OperationalError) as caught:
        inputs.db.execute('WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<100000) SELECT sum(x) FROM n').fetchone()
    classified=mp.preparation_error(caught.value)
    assert isinstance(classified,PreparationDeferred)
    assert caught.value.sqlite_errorcode == sqlite3.SQLITE_INTERRUPT
    inputs.close()


def source_for_preservation(root, rows=100):
    root.mkdir()
    with sqlite3.connect(root/'lattice.sqlite3') as db:
        for name,key in [('events','seq'),('ledger_changes','seq'),('append_integrity','seq'),('schema_migrations','version'),('payloads','id')]:
            db.execute(f'CREATE TABLE {name}({key} INTEGER PRIMARY KEY,value TEXT)')
        db.execute('CREATE TRIGGER ledger_payloads_insert AFTER INSERT ON payloads BEGIN SELECT 1; END')
        db.executemany('INSERT INTO payloads VALUES(?,?)',[(i,'x'*2048) for i in range(rows)])


def test_aggregate_inventory_preservation_and_journal_refuse(tmp_path):
    source=tmp_path/'source';source_for_preservation(source, rows=24)
    root=tmp_path/'qualified';root.mkdir();(root/'one').write_bytes(b'x')
    limits=PreparationLimits(spool_bytes=160*1024)
    inputs=install.QualifiedInputs(limits=limits,home=tmp_path/'inventory')
    inputs.tree(root)
    observed=[]
    real_check=inputs.budget.check
    def check():
        sizes={str(p)+suffix:Path(str(p)+suffix).stat().st_size for p in inputs.budget.paths for suffix in ('','-journal','-wal','-shm') if Path(str(p)+suffix).exists()}
        observed.append(sizes)
        real_check()
    inputs.budget.check=check
    proof=mp.Preservation(tmp_path/'proof/originals.sqlite3',limits=limits,budget=inputs.budget)
    try:
        with pytest.raises(PreparationDeferred): proof.capture(source)
        assert any(sum(sizes.values())>limits.spool_bytes and all(v<=limits.spool_bytes for v in sizes.values()) for sizes in observed)
        assert any(k.endswith('-journal') and v>0 for sizes in observed for k,v in sizes.items())
        assert json.loads(proof.status_path.read_text())['phase']=='failed'
        assert inputs.path.exists() and proof.path.exists()
    finally: inputs.close()


def test_preservation_sqlite_full_is_deferred(tmp_path):
    source=tmp_path/'source';source_for_preservation(source)
    proof=mp.Preservation(tmp_path/'proof/originals.sqlite3',limits=PreparationLimits(spool_bytes=4096))
    with pytest.raises(PreparationDeferred,match='SQLite resource') as caught: proof.capture(source)
    assert caught.value.__cause__.sqlite_errorcode==sqlite3.SQLITE_FULL
    assert json.loads(proof.status_path.read_text())['phase']=='failed'


@pytest.mark.parametrize('late',[False,True])
def test_child_real_ipc_remaining_timeout_and_late_response(tmp_path,monkeypatch,late):
    clock=[0.0];monkeypatch.setattr(mp.time,'monotonic',lambda:clock[0])
    parent,child=socket.socketpair();permit=MigrationPermit(child.fileno(),deadline=120)
    clock[0]=70
    snapshot=tmp_path/'snapshot';snapshot.mkdir();(snapshot/'snapshot.json').write_bytes(b'{}')
    errors=[]
    def respond():
        try:
            with parent.makefile('rb') as stream: request=json.loads(stream.readline())
            clock[0]=121 if late else 71
            parent.sendall(mp.canonical_bytes(dict(approved=True,request=request,snapshot=str(snapshot),manifest_sha256=mp.file_digest(snapshot/'snapshot.json')))+b'\n')
        except BaseException as error: errors.append(error)
    worker=threading.Thread(target=respond);worker.start()
    try:
        if late:
            with pytest.raises(OSError,match='deadline'): permit.consume(tmp_path,current_schema=16,target_schema=17)
        else:
            assert permit.consume(tmp_path,current_schema=16,target_schema=17)==snapshot
        # The real duplicated socket was set to the remaining 50s before recv.
        assert permit.socket.gettimeout()==50  # closed sockets retain timeout metadata
    finally:
        worker.join(2);parent.close();child.close()
    assert not worker.is_alive() and not errors


def test_child_real_ipc_timeout_uses_remaining_not_initial_budget(tmp_path,monkeypatch):
    clock=[0.0];monkeypatch.setattr(mp.time,'monotonic',lambda:clock[0])
    parent,child=socket.socketpair();permit=MigrationPermit(child.fileno(),deadline=120)
    clock[0]=119.98
    start=time.perf_counter()
    try:
        with pytest.raises(TimeoutError): permit.consume(tmp_path,current_schema=16,target_schema=17)
        assert time.perf_counter()-start<1
        assert parent.recv(65536).endswith(b'\n')
    finally: parent.close();child.close()


@pytest.mark.parametrize('late',[False,True])
def test_parent_real_ipc_deadline_propagation_and_no_late_grant(tmp_path,monkeypatch,late):
    clock=[0.0];monkeypatch.setattr(mp.time,'monotonic',lambda:clock[0])
    target=tmp_path/'candidate';target.mkdir();(target/'runtime.json').write_bytes(b'{}')
    home=tmp_path/'evidence';home.mkdir()
    permit=install.PublicationPermit.__new__(install.PublicationPermit)
    permit.target=target;permit.home=home;permit.snapshot=tmp_path;permit.snapshot_digest='digest';permit.limits=PreparationLimits(seconds=120);permit.lease=0
    received=[];commands=[];waits=[];workers=[]
    class Process:
        pid=1234
        def wait(self,timeout): waits.append(timeout);return 0
    def popen(command,**kwargs):
        commands.append(command)
        child_socket=socket.socket(fileno=os.dup(int(command[-2])))
        def child():
            with child_socket:
                child_socket.sendall(b'{"pid":1234}\n')
                with child_socket.makefile('rb') as stream: received.append(stream.readline())
        worker=threading.Thread(target=child);worker.start();workers.append(worker)
        return Process()
    monkeypatch.setattr(install.subprocess,'Popen',popen)
    def authorize(request,*,deadline):
        assert deadline==120
        clock[0]=121 if late else 70
        return dict(approved=True)
    permit.authorize=authorize
    try:
        if late:
            with pytest.raises(PreparationDeferred,match='deadline'): permit.run(0)
        else: permit.run(0)
    finally:
        for worker in workers: worker.join(2)
    assert float(commands[0][-1])==120
    assert received==[b''] if late else json.loads(received[0])==dict(approved=True)
    assert waits==([] if late else [50])


def test_giant_single_directory_streamed_queue_rss(tmp_path,monkeypatch,record_property):
    root=tmp_path/'giant';root.mkdir()
    count=5000
    for i in range(count): (root/(str(i)+'x'*160)).write_bytes(b'x')
    inputs=install.QualifiedInputs(limits=PreparationLimits(),home=tmp_path/'spool')
    real_scandir=os.scandir
    class StreamingOnly:
        def __init__(self,path): self.inner=real_scandir(path)
        def __enter__(self): return self
        def __exit__(self,*args): self.inner.close()
        def __iter__(self): return self
        def __next__(self): return next(self.inner)
        def __length_hint__(self): raise AssertionError('directory materialized as a Python collection')
    monkeypatch.setattr(install.os,'scandir',StreamingOnly)
    before=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    try:
        inputs.tree(root);inputs.verify()
        after=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        # macOS reports bytes, Linux KiB. Bound this measured sample only.
        import sys
        delta=(after-before)*(1 if sys.platform=='darwin' else 1024)
        record_property('entries',count);record_property('peak_rss_growth_bytes',delta)
        record_property('spool_bytes',inputs.path.stat().st_size)
        record_property('scan_seconds',inputs.last_verification_seconds)
        assert delta<32*1024*1024
        assert inputs.db.execute('SELECT count(*) FROM baseline').fetchone()[0]==count+1
    finally: inputs.close()


def test_actual_sqlite_journal_causes_aggregate_refusal(tmp_path):
    inventory=tmp_path/'inventory.sqlite3'
    preservation=tmp_path/'preservation.sqlite3'
    with closing(sqlite3.connect(inventory)) as first, closing(sqlite3.connect(preservation)) as second:
        for db in (first,second):
            db.execute('CREATE TABLE payload(value BLOB)')
            db.execute('INSERT INTO payload VALUES(?)',(b'x'*32768,))
            db.commit()
        base=inventory.stat().st_size+preservation.stat().st_size
        limits=PreparationLimits(spool_bytes=base)
        budget=mp.PreparationBudget(limits)
        budget.add(inventory);budget.add(preservation)
        budget.check()  # Inclusive aggregate boundary, before the transaction.
        second.execute('UPDATE payload SET value=?',(b'y'*32768,))
        journal=Path(str(preservation)+'-journal')
        assert journal.stat().st_size>0
        assert inventory.stat().st_size+preservation.stat().st_size==base
        with pytest.raises(PreparationDeferred,match='aggregate'): budget.check()
        second.rollback()
        budget.check()


def test_fragmented_real_ipc_cannot_extend_deadline(tmp_path,monkeypatch):
    clock=[70.0];monkeypatch.setattr(mp.time,'monotonic',lambda:clock[0])
    parent,child=socket.socketpair()
    timeouts=[]
    class ObservedSocket:
        def settimeout(self,value):
            timeouts.append(value);child.settimeout(value)
        def recv(self,size):
            raw=child.recv(1)
            clock[0]+=25
            return raw
    try:
        parent.sendall(b'abc\n')
        with pytest.raises(PreparationDeferred,match='deadline'):
            mp.receive_permit_message(ObservedSocket(),120)
        assert timeouts==[50,25]
    finally:
        parent.close();child.close()
