"""Prepared actual-boundary tests; not executed or installed-route qualification.

Planted files, independent SQLite reads and observed filesystem/VM work are the
oracles. Tests execute actual PayloadScratch + Capture publication/ready paths;
they do not invoke native publication, a provider, or the complete backup worker.
"""
from contextlib import closing
from pathlib import Path
import sqlite3
import json
import time
from unittest.mock import patch

import pytest

from lattice.allocation_members import MemberAccounting, PAGE, member_effect, publication_group, settle_publication_group
from lattice.backup_allocation import AllocationLedger
from lattice.payload_scratch import PayloadScratch
from lattice.repository_online import _Capture
from lattice.repository_operation import operation
from lattice.snapshot_capture import Capture, CaptureLimits
from lattice.snapshot_index import DEFAULT_LIMITS, JobResources, SnapshotResourceRefusal
from lattice.durability import sync_checkpoint
from lattice.snapshot_repository import atomic


class Qualification:
    """Planted authority for synthetic routes only; never deploy this class."""
    def __init__(self, ledger):
        self.ledger, self.available, self.closed = ledger, True, True
        self.bindings = {}

    def capture_scope(self, scope, lease):
        binding = dict(scope=str(scope),execution=self.ledger.execution,
            baseline=self.ledger.baseline,code='synthetic-exact-code',routes='synthetic-no-legacy-writers')
        self.bindings[str(scope)] = binding
        return binding

    def validate(self, binding, lease):
        return self.available and self.bindings.get(binding['scope']) == binding

    def close(self, binding, revision, lease):
        return self.closed and self.validate(binding,lease)

    def reopen(self, binding, lease):
        return self.closed and self.validate(binding,lease)

    def recover(self, binding, effect, lease):
        return self.closed and self.validate(binding,lease)


def read(ledger, sql, args=()):
    with closing(sqlite3.connect((ledger.home/'ledger.sqlite3').as_uri()+'?mode=ro',uri=True)) as db:
        return db.execute(sql,args).fetchall()


@pytest.fixture
def prepared(tmp_path):
    repo,control = tmp_path/'repo',tmp_path/'control'
    repo.mkdir(); control.mkdir()
    home=control/'online-test'; home.mkdir()
    with operation(repo) as lease:
        ledger=AllocationLedger(control/'allocation-test',roots={repo:'native-repository',control:'control'},
            excluded=(control/'allocation-test',),execution='test',lease=lease,repository=repo,
            freshness=6,max_entries=256,max_sample_entries=8192)
        while not ledger.inventory_step():
            pass
        qualification=Qualification(ledger)
        members=MemberAccounting(ledger,qualification)
        with ledger.activate():
            scratch=PayloadScratch(repo,control,'backup-test',{'unit':'synthetic'},lease)
            capture=Capture.__new__(Capture)
            capture.resources=None; capture.payload_bytes=0
            capture.staging=home/('.lattice-online-'+'a'*32)
            capture.work=home/'work'; capture.work.mkdir()
            assert scratch.claim(capture.staging,'capture')
            capture.make_directory(capture.staging)
            scratch.created(capture.staging)
            try:
                yield ledger,members,qualification,scratch,capture
            finally:
                # Closing the DB directly keeps deliberately failed intent for
                # diagnosis; failed tests must not turn into disposal attempts.
                scratch.db.close()
                ledger.close()


def observed_sample(ledger, root):
    visits=[]; scans=[]; vm=[0]
    lstat,scandir=Path.lstat,__import__('os').scandir
    def stat_path(path,*args,**kwargs):
        if path.is_relative_to(root):
            visits.append(str(path))
        return lstat(path,*args,**kwargs)
    def scan_path(path,*args,**kwargs):
        if not isinstance(path,int) and Path(path).is_relative_to(root):
            scans.append(str(path))
            raise AssertionError('complete capture descendants were recursively enumerated')
        return scandir(path,*args,**kwargs)
    def instructions():
        vm[0]+=100
        return 0
    ledger.db.set_progress_handler(instructions,100)
    try:
        with patch.object(Path,'lstat',stat_path),patch('os.scandir',scan_path):
            result=ledger.sample()
    finally:
        ledger.db.set_progress_handler(None,0)
    assert result['state']=='complete'
    assert result['sampling_work']['consumed']<=8192
    assert len(visits)<256 and not scans
    # This ceiling is deliberately independent of the number of planted files.
    assert vm[0]<20000
    return result,vm[0],len(visits)


def test_8200_flat_files_active_ready_reopen_and_bounded_work(prepared, record_property):
    ledger,members,q,scratch,capture=prepared
    baseline=ledger.baseline
    bases=read(ledger,'SELECT domain,base FROM totals ORDER BY domain')
    root=capture.staging
    expected=0
    expected_members=[]
    commits = [0]
    publication_seconds = 0.0
    started = time.monotonic()
    def trace(sql):
        if sql.strip().lower() == 'commit':
            commits[0] += 1
    for first_index in range(0, 8200, 64):
        end_index = min(first_index+64, 8200)
        targets = [root/f'f{index:05d}' for index in range(first_index, end_index)]
        phase_started = time.monotonic()
        ledger.db.set_trace_callback(trace)
        try:
            with publication_group(targets):
                for index in range(first_index, end_index):
                    temporary=capture.work/'next'
                    temporary.write_bytes(b'x')
                    capture.publish_file(temporary,root/f'f{index:05d}',1)
                    info=(root/f'f{index:05d}').stat()
                    amount=max(info.st_size,info.st_blocks*512)
                    expected+=amount
                    expected_members.append((str(root/f'f{index:05d}'),info.st_dev,info.st_ino,amount))
                sync_checkpoint(root,targets,{root})
                settle_publication_group()
        finally:
            ledger.db.set_trace_callback(None)
            publication_seconds += time.monotonic()-phase_started
        if end_index in (256,4096,8200):
            observed_sample(ledger,root)
    assert commits[0] == 258
    record_property('publication_accounting_commits',commits[0])
    record_property('publication_seconds_including_sync',publication_seconds)
    assert read(ledger,'SELECT count(*) FROM member_paths WHERE scope=?',(str(root),))==[(8201,)]
    actual={row[0]:row[1:] for row in read(ledger,'''SELECT files.path,files.dev,files.ino,files.base,growth.amount
        FROM files JOIN growth USING(dev,ino,birth) WHERE files.path>=? AND files.path<?''',
        (str(root)+'/',str(root)+'0'))}
    assert all(actual[name][:3]==(dev,ino,0) and actual[name][3]>=amount
               for name,dev,ino,amount in expected_members)
    assert read(ledger,'SELECT 1 FROM state WHERE k=?',('watch:'+str(root),))==[]
    # An actively open publication has bounded direct measurement even while
    # >8192 completed siblings occupy the same directory.
    active=root/'active'
    effect,revision=members.begin(str(root),(active,))
    active.write_bytes(b'active bytes')
    first=observed_sample(ledger,root)[0]
    assert first['sampling_work']['by_stage']['capture-active-members']<=64
    members.finish(effect,revision)
    assert read(ledger,'SELECT 1 FROM member_effects WHERE token=?',(effect,))==[]
    # Actual ready() uses independently committed closure pages. Observe the
    # first committed cursor from another DB connection, then replace adapter.
    assert members.close_step(root) is False
    cursor=read(ledger,'SELECT state,cursor FROM member_roots WHERE scope=?',(str(root),))
    assert cursor[0][0]=='closing' and cursor[0][1]
    replacement=MemberAccounting(ledger,q)
    pages=[]
    original=replacement.close_step
    def page(scope):
        done=original(scope); pages.append(replacement.last_close_work)
        return done
    with patch.object(replacement,'close_step',page):
        scratch.ready(root)
    assert len(pages)>1 and max(pages)<=PAGE
    assert scratch.db.execute('SELECT ready FROM roots WHERE path=?',(scratch.relative(root),)).fetchone()==(1,)
    closed=observed_sample(ledger,root)[0]
    assert closed['domains']['control']['positive_growth_bytes']>=expected
    assert ledger.baseline==baseline
    assert read(ledger,'SELECT domain,base FROM totals ORDER BY domain')==bases
    old_growth={tuple(row[:3]):row[3] for row in read(ledger,'SELECT dev,ino,birth,amount FROM growth')}
    token,revision=read(ledger,'SELECT token,revision FROM member_roots WHERE scope=?',(str(root),))[0]
    with pytest.raises(OSError,match='stale'):
        replacement.reopen(root,token,revision-1)
    replacement.reopen(root,token,revision)
    temporary=capture.work/'next'; temporary.write_bytes(b'new allocation')
    capture.publish_file(temporary,root/'f00000',14)
    after=observed_sample(ledger,root)[0]
    assert after['domains']['control']['positive_growth_bytes']>=closed['domains']['control']['positive_growth_bytes']
    new_growth={tuple(row[:3]):row[3] for row in read(ledger,'SELECT dev,ino,birth,amount FROM growth')}
    assert all(new_growth[key]>=amount for key,amount in old_growth.items())
    scratch.ready(root)
    observed_sample(ledger,root)
    record_property('large_case_seconds_before_false_watch',time.monotonic()-started)
    assert ledger.freshness == 6 and ledger.max_sample_entries == 8192
    # Deliberately reintroduce the old recursive registration in the private
    # ledger: the ordinary watch API correctly forbids this invalid state.
    with ledger.serialized():
        ledger.db.execute('INSERT INTO state VALUES(?,?)',
            ('watch:'+str(root),json.dumps({'domain':'control','tree':True})))
        ledger.db.commit()
    with pytest.raises(SnapshotResourceRefusal,match='allocation sampling work bound exceeded: tree-members'):
        ledger.sample()
    assert ledger.sampling_work['complete'] is False
    assert ledger.sampling_work['refusals'] > 0


def test_intent_before_effect_failure_reentry_and_missing_qualification(prepared):
    ledger,members,q,scratch,capture=prepared
    target=capture.staging/'late'
    original=members.begin
    def independent(*args,**kwargs):
        effect,revision=original(*args,**kwargs)
        assert not target.exists()
        assert read(ledger,'SELECT state FROM member_effects WHERE token=?',(effect,))==[('active',)]
        return effect,revision
    with patch.object(members,'begin',independent):
        with pytest.raises(OSError,match='planted interruption'):
            with member_effect(target):
                target.write_bytes(b'retained')
                raise OSError('planted interruption')
    with pytest.raises(OSError,match='failed capture effect'):
        ledger.sample()
    effect=read(ledger,'SELECT token FROM member_effects')[0][0]
    q.closed=False
    with pytest.raises(OSError,match='closure'):
        members.recover(effect)
    q.closed=True
    replacement=MemberAccounting(ledger,q)
    replacement.recover(effect)
    observed_sample(ledger,capture.staging)
    ledger.member_accounting=None
    with pytest.raises(OSError,match='bound member adapter'):
        ledger.sample()
    with pytest.raises(OSError,match='bound member adapter'):
        with member_effect(target):
            pytest.fail('missing adapter admitted write')
    ledger.member_accounting=replacement
    q.available=False
    with pytest.raises(OSError,match='qualification'):
        capture.publish_file(capture.work/'missing',target,1)
    assert target.read_bytes()==b'retained'


def test_overlap_freeze_uncovered_watch_and_false_closure(prepared):
    ledger,members,q,scratch,capture=prepared
    root=capture.staging
    with pytest.raises(OSError,match='overlapping'):
        members.claim(root/'nested')
    with pytest.raises(OSError,match='unmediated tree'):
        ledger.watch(root,tree=True)
    with pytest.raises(OSError,match='committed member intent'):
        ledger.watch(root/'uncovered-writer')
    # Independent mutation outside the qualified route must fail final member
    # measurement; a matching root inode or terminal status does not suffice.
    temporary=capture.work/'next'; temporary.write_bytes(b'original')
    capture.publish_file(temporary,root/'member',8)
    (root/'member').write_bytes(b'planted unmediated growth')
    with pytest.raises(OSError,match='outside mediated'):
        scratch.ready(root)
    assert scratch.db.execute('SELECT ready FROM roots WHERE path=?',(scratch.relative(root),)).fetchone()==(0,)
    assert read(ledger,'SELECT state FROM member_roots')==[('closing',)]
    with pytest.raises(OSError,match='frozen'):
        with member_effect(root/'forbidden'):
            pytest.fail('closure admitted late effect')


def test_manifest_atomic_and_semantic_resolver_use_member_publication(prepared):
    ledger,members,q,scratch,capture=prepared
    atomic(capture.staging/'snapshot.json',{'synthetic':True})
    assert read(ledger,'SELECT 1 FROM member_paths WHERE path=?',(str(capture.staging/'snapshot.json'),))==[(1,)]
    # Real _Capture.resolve inherited branch materializes outside the large
    # tree, then delegates to Capture.publish_file; no recursive parent watch.
    online=_Capture.__new__(_Capture)
    online.staging,online.work=capture.staging,capture.work
    online.resources=None; online.payload_bytes=0
    online.metrics={'inherited_semantic_files_read':0,'inherited_semantic_bytes_read':0}
    online.temporary=None; online.work_extra_bytes=0
    online.check=lambda:None
    class Inheritance:
        def choose(self,name): return ('d'*64,1,0o600,'n','member')
        def fetch(self,entry,target): target.write_bytes(b'x')
    online.inheritance=Inheritance()
    target=online.resolve('d'*64)
    assert target.read_bytes()==b'x'
    assert read(ledger,'SELECT 1 FROM member_paths WHERE path=?',(str(target),))==[(1,)]
    observed_sample(ledger,capture.staging)


def test_actual_capture_constructor_reentry_precedes_state_open(prepared, tmp_path):
    ledger,members,q,scratch,_=prepared
    source=tmp_path/'source'; source.mkdir()
    with closing(sqlite3.connect(source/'lattice.sqlite3')) as db:
        db.execute('CREATE TABLE planted(value TEXT)')
        db.commit()
    home=scratch.control/'online-ctor'; home.mkdir()
    config=CaptureLimits()
    resources=JobResources(directory=home/'tmp',max_spool_bytes=config.max_spool_bytes,
        deadline=time.monotonic()+config.deadline_seconds)
    with resources.activate():
        original=Capture(source,home,None,config,DEFAULT_LIMITS,'synthetic','revision',payload_scratch=scratch)
        root=original.staging
        assert original.resources is resources
        assert resources.directory == original.work/'spools'
        assert ledger.domain(resources.directory) == 'control'
        original.db.close()
        if original._status_paths is not None:
            resources.unregister(original._status_paths)
        revision=read(ledger,'SELECT revision FROM member_roots WHERE scope=?',(str(root),))[0][0]
        resumed=Capture(source,home,root,config,DEFAULT_LIMITS,'synthetic','revision',payload_scratch=scratch)
        assert resumed.resources is resources
        assert resources.directory == resumed.work/'spools'
        assert ledger.domain(resources.directory) == 'control'
        resumed.db.close()
        if resumed._status_paths is not None:
            resources.unregister(resumed._status_paths)
        assert read(ledger,'SELECT revision FROM member_roots WHERE scope=?',(str(root),))==[(revision+1,)]
        ledger.member_accounting=None
        # The intended assertion is an ownership refusal, before job_connect can
        # open/recover the capture state, rather than an unrelated open error.
        with patch('lattice.snapshot_capture.job_connect',side_effect=AssertionError('state open reached')):
            with pytest.raises(OSError,match='bound member adapter'):
                Capture(source,home,root,config,DEFAULT_LIMITS,'synthetic','revision',payload_scratch=scratch)
        ledger.member_accounting=members
        effect,_=members.begin(str(root),(root/'interrupted',))
        with pytest.raises(OSError,match='pending member recovery'):
            Capture(source,home,root,config,DEFAULT_LIMITS,'synthetic','revision',payload_scratch=scratch)
        members.recover(effect)


def test_overlapping_effects_and_stale_finish_cannot_erase_pending_owner(prepared):
    ledger,members,q,scratch,capture=prepared
    root=capture.staging
    first,revision=members.begin(str(root),(root/'first',))
    second,other_revision=members.begin(str(root),(root/'second',))
    (root/'first').write_bytes(b'first')
    (root/'second').write_bytes(b'second')
    members.finish(first,revision)
    assert read(ledger,'SELECT token FROM member_effects')==[(second,)]
    with pytest.raises(OSError,match='stale'):
        members.finish(second,other_revision-1)
    token=read(ledger,'SELECT token FROM member_roots WHERE scope=?',(str(root),))[0][0]
    with pytest.raises(OSError,match='overlaps unresolved'):
        members.reopen(root,token,revision)
    with pytest.raises(OSError,match='overlaps unresolved'):
        scratch.ready(root)
    observed_sample(ledger,root)
    members.finish(second,other_revision)
    scratch.ready(root)
