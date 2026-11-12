"""Bounded lifetime proofs; real SQLite/admission, modeled native transport.

Disposal is recorded through the existing injected backend, never unlinked.
"""
from contextlib import closing
from dataclasses import replace
from pathlib import Path
import os
import sqlite3
import time

import pytest
from lattice import snapshot_repository as sr, payload_scratch as ps
from lattice.repository_checkpoint import Checkpoints, connect
from lattice.snapshot_index import JobResources, SnapshotResourceRefusal
from cold_import_transport import Transport


@pytest.fixture
def rig(tmp_path, monkeypatch):
    repo=object.__new__(sr.Repository)
    repo.control=tmp_path/'control';repo.control.mkdir()
    repo.path=tmp_path/'repository';repo.path.mkdir()
    repo.repository_id='a'*64
    repo.binary=Path(__file__)  # Identity of this fixture's substituted native transport.
    repo.limits=sr.RepositoryLimits(batch_files=2,min_free_bytes=1)
    repo._operation=repo._lock=None;repo.fault=repo.cancel=None
    repo.commands=repo.command_seconds=0
    repo.metrics=dict(admitted_files=0,admitted_bytes=0,readback_bytes=0,inherited_payload_reads=0)
    native=Transport(repo.control);repo.run=native.run
    retired=[];retire=ps.PayloadScratch.retire
    def record(path, directory):
        retired.append((path,directory))
    monkeypatch.setattr(ps.PayloadScratch,'retire',lambda self,**kw:retire(self,**kw,dispose=record))
    def forbidden(*a,**kw):raise AssertionError('fixture forbids physical deletion')
    monkeypatch.setattr(os,'unlink',forbidden);monkeypatch.setattr(os,'rmdir',forbidden)
    with repo.operation() as lease, closing(ps.PayloadScratch(repo.path,repo.control,'backup-import27',{'success':'separate-import-receipt'},lease)) as owner, closing(Checkpoints(repo)) as store:
        repo.payload_scratch=owner
        yield repo,native,lease,owner,store,retired


def group(repo, unit, value=None):
    raw=sr.canonical_bytes(value or {'children':{'a':'1'*64}})
    name='n_'+sr.sha(raw)
    root=repo.control/('batch-'+unit)/'node-sources'
    return {name:(root/name,sr.sha(raw),len(raw))},{name:raw},root


def admit(rig, unit, *, callback=None, value=None):
    repo,native,lease,owner,store,calls=rig
    files,raw,root=group(repo,unit,value)
    receipt=repo.admit(unit,files,node_sources=raw,operation_lease=lease,
        on_verified=callback or (lambda r,m:store.add_batch(r,local_nodes=raw,manifest=m)))
    return receipt,root


def test_node_sources_claim_before_create_and_retire_after_catalog(rig,monkeypatch):
    repo,native,lease,owner,store,calls=rig
    claim=ps.PayloadScratch.claim;seen=[]
    def observed(self,path,kind):
        if kind=='node-source':
            assert not path.exists()
            seen.append(path)
        return claim(self,path,kind)
    monkeypatch.setattr(ps.PayloadScratch,'claim',observed)
    record=ps.PayloadScratch.ready
    def ready(self,path):
        if path.name=='node-sources':
            assert store.db.execute('SELECT count(*) FROM imported').fetchone()[0]==1
        return record(self,path)
    monkeypatch.setattr(ps.PayloadScratch,'ready',ready)
    receipt,root=admit(rig,'job-nodes-0')
    assert seen==[root]
    assert any(p.parent==root and not d for p,d in calls)
    assert owner.status()['state']=='awaiting-success'
    assert [c[0] for c in native.calls].count('backup')==1
    assert [c[0] for c in native.calls].count('restore')==1
    assert receipt['verified_epoch']>0


def test_receipt_retry_reconciles_without_sources_upload_readback_or_age_refresh(rig,monkeypatch):
    repo,native,lease,owner,store,calls=rig
    receipt,root=admit(rig,'job-nodes-0')
    raw_receipt=(root.parent/'receipt.json').read_bytes();before=list(native.calls)
    root.rename(root.with_name('retained-source-for-proof'))
    def no_materialization(*a,**kw):raise AssertionError('completed node sources rematerialized')
    stage=sr.StagingBatch.stage
    def only_controls(self,path,*a,**kw):
        if path.parent.name=='node-sources':no_materialization()
        return stage(self,path,*a,**kw)
    monkeypatch.setattr(sr.StagingBatch,'stage',only_controls)
    second,_=admit(rig,'job-nodes-0')
    assert second==receipt and (root.parent/'receipt.json').read_bytes()==raw_receipt
    assert not root.exists()
    assert [c[0] for c in native.calls[len(before):]]==['snapshots','dump']


def test_receipt_before_catalog_failure_retains_source_then_retry_settles(rig):
    repo,native,lease,owner,store,calls=rig
    def fail(*a):raise InterruptedError('catalog admission interrupted')
    with pytest.raises(InterruptedError):admit(rig,'job-nodes-0',callback=fail)
    _,_,root=group(repo,'job-nodes-0')
    assert root.is_dir() and not any(p.is_relative_to(root) for p,d in calls)
    assert (root.parent/'receipt.json').is_file()
    before=len(native.calls)
    def retry_catalog(r,m):
        assert not any(p.is_relative_to(root) for p,d in calls), 'source retired before catalog admission'
        _,raw,_=group(repo,'job-nodes-0')
        store.add_batch(r,local_nodes=raw,manifest=m)
    admit(rig,'job-nodes-0',callback=retry_catalog)
    assert any(p.parent==root for p,d in calls)
    assert not any(c[0] in ('backup','restore') for c in native.calls[before:])


def test_existing_unclassified_sources_and_legacy_flat_nodes_are_retained(rig):
    repo,native,lease,owner,store,calls=rig
    files,raw,root=group(repo,'job-nodes-0');root.mkdir(parents=True)
    for name,value in raw.items():(root/name).write_bytes(value)
    legacy=repo.control/'checkpoint-job';legacy.mkdir();(legacy/next(iter(raw))).write_bytes(next(iter(raw.values())))
    admit(rig,'job-nodes-0')
    assert not any(p.is_relative_to(root) or p.is_relative_to(legacy) for p,d in calls)
    assert owner.db.execute('SELECT 1 FROM roots WHERE path=?',(str(root.relative_to(repo.control)),)).fetchone() is None


def test_corrupt_node_readback_retains_all_sources_without_retirement(rig):
    repo,native,lease,owner,store,calls=rig;native.defect='payload'
    with pytest.raises(OSError):admit(rig,'job-nodes-0')
    assert not calls
    assert not (repo.control/'batch-job-nodes-0/receipt.json').exists()


@pytest.mark.parametrize('defect',['digest','path','raw','callback'])
def test_node_source_intent_rejects_wrong_catalog_or_scope(rig,defect):
    repo,native,lease,owner,store,calls=rig;files,raw,root=group(repo,'job-nodes-0');name=next(iter(raw))
    callback=lambda r,m:store.add_batch(r,local_nodes=raw,manifest=m)
    if defect=='digest':files[name]=(files[name][0],'f'*64,files[name][2])
    if defect=='path':files[name]=(repo.control/name,*files[name][1:])
    if defect=='raw':raw[name]=raw[name]+b' '
    if defect=='callback':callback=None
    with pytest.raises(OSError):repo.admit('job-nodes-0',files,node_sources=raw,operation_lease=lease,on_verified=callback)
    assert not native.calls and not root.exists()


@pytest.mark.parametrize('field',['files','repository_id','verified_epoch','basis'])
def test_completed_receipt_corruption_refuses_without_payload_activity(rig,field):
    repo,native,lease,owner,store,calls=rig
    receipt,root=admit(rig,'job-nodes-0');path=root.parent/'receipt.json'
    bad=dict(receipt);bad[field]= {} if field=='files' else 0 if field=='verified_epoch' else 'f'*64
    sr.atomic(path,bad)
    # No scratch path needed for full receipt validation: ordinary retry too.
    repo.payload_scratch=None;before=len(native.calls)
    with pytest.raises(OSError,match='receipt binding differs'):admit(rig,'job-nodes-0')
    assert not any(c[0] in ('backup','restore') for c in native.calls[before:])


def test_full_checkpoint_bounds_groups_and_keeps_pending_catalog(rig):
    repo,native,lease,owner,store,calls=rig
    src=repo.control/'source';src.write_bytes(b'one source shared by distinct paths')
    digest,size=sr.identity(src);expected={f'file{i}':(digest,size) for i in range(7)}
    result=store.publish('job',((name,src,digest,size) for name in expected),expected=expected,operation_lease=lease)
    assert result['repository_verified']
    assert store.db.execute('SELECT count(*) FROM pending').fetchone()[0]>7
    assert not list((repo.control/'checkpoint-job').glob('n_*'))
    roots=owner.db.execute("SELECT path FROM roots WHERE kind='node-source'").fetchall()
    assert len(roots)>1
    for root, in roots:
        members=list((repo.control/root).glob('n_*'))
        assert 1<=len(members)<=2
        assert all(any(p==member for p,d in calls) for member in members)
    assert all(len(sr.document(p)['files'])<=2 for p in repo.control.glob('batch-job-nodes-*/intent.json'))


def test_catalog_membership_state_and_lifecycle_share_aggregate_job_accounting(rig):
    repo,native,lease,owner,store,calls=rig
    job=JobResources(directory=repo.control,max_spool_bytes=64*1024**2)
    with job.activate(),closing(connect(repo.control/'one.sqlite3',64*1024**2)) as first,closing(connect(repo.control/'two.sqlite3',64*1024**2)) as second,closing(ps.PayloadScratch(repo.path,repo.control,'backup-second',{},lease)) as scratch:
        assert len(job.paths)==12
        first.execute('CREATE TABLE data(raw BLOB)');first.execute('INSERT INTO data VALUES(zeroblob(8192))');first.commit()
        second.execute('CREATE TABLE data(raw BLOB)');second.execute('INSERT INTO data VALUES(zeroblob(8192))');second.commit()
        job.poll(force=True)
        assert job.known_bytes>=32768
        job.max_spool_bytes=job.known_bytes-1
        job.last_sample=0  # Reach the existing sampling cadence deterministically.
        with pytest.raises(SnapshotResourceRefusal):first.execute('SELECT 1')
    assert not job.paths


def test_sql_progress_checks_during_single_statement(rig):
    repo,*_=rig
    job=JobResources(directory=repo.control,max_spool_bytes=64*1024**2)
    with job.activate(),closing(connect(repo.control/'progress.sqlite3',64*1024**2)) as db:
        polls=[]
        original=job.poll
        def poll(**kw):
            polls.append(1)
            if len(polls)>4:raise SnapshotResourceRefusal('planted aggregate refusal')
            original(**kw)
        job.poll=poll
        with pytest.raises(SnapshotResourceRefusal,match='planted aggregate refusal'):
            db.execute('WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<100000) SELECT sum(x) FROM n').fetchone()
        assert len(polls)==5
