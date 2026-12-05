"""Recorded disposal; independent planted census and bounded fake clock."""
from contextlib import closing
import os
from pathlib import Path
import subprocess
import sys

import pytest

from test_payload_lifecycle import sandbox, no_deletion, environment, scope, stage, authority
from lattice import payload_scratch as payload
from lattice.repository_operation import operation


def _buffer_crossing_entries(root: Path, content: bytes) -> set[Path]:
    # 200-byte basenames make this roster exercise multiple native read
    # buffers on both APFS and the Linux release host.
    suffix = "x" * 189
    paths = set()
    for index in range(700):
        path = root / f"entry-{index:04d}-{suffix}"
        path.write_bytes(content)
        paths.add(path)
    return paths



def test_large_directory_frontier_advances_after_reopen(sandbox, monkeypatch):
    environment(sandbox)
    with operation(sandbox/'repository') as lease:
        with closing(scope(sandbox,lease)) as s:
            root=stage(s)
            expected = {root / "payload"} | _buffer_crossing_entries(root, b"planted")
            s.authorize(authority(s))
        observed=[];offsets=set();original=os.stat
        def counted(path,*a,**kw):
            if kw.get('dir_fd') is not None and not kw.get('follow_symlinks',True):
                observed.append(str(path))
            return original(path,*a,**kw)
        with monkeypatch.context() as guard:
            guard.setattr(os,'stat',counted)
            previous=0
            for _ in range(60):
                with closing(scope(sandbox,lease)) as s:
                    result=s.retire(max_paths=0,max_plan_entries=17,dispose=lambda *v:pytest.fail('planning disposed bytes'))
                    current=result['planned_paths']
                    assert previous < current <= previous+18 or result['unplanned_roots']==0
                    previous=current
                    offsets.update(r[0] for r in s.db.execute('SELECT offset FROM scan_cursor'))
                    if result['unplanned_roots']==0:break
            else:pytest.fail('bounded opportunities never finished planning')
        assert len(offsets)>1, 'fixture must cross a native directory buffer'
        assert len(observed)==len(expected)+1
        with closing(scope(sandbox,lease)) as s:
            actual={s.control/r[0] for r in s.db.execute('SELECT path FROM paths WHERE directory=0')}
            assert actual==expected
            calls=[]
            assert s.retire(max_paths=3,dispose=lambda p,d:calls.append(p))['settled_paths']==3
            assert len(calls)==3
            assert s.retire(dispose=lambda p,d:calls.append(p))['state']=='retired'
            assert set(calls)==expected and len(calls)==len(expected)


def test_deadline_advances_without_repeating_identity_work(sandbox,monkeypatch):
    environment(sandbox)
    with operation(sandbox/'repository') as lease:
        with closing(scope(sandbox,lease)) as s:
            root=stage(s)
            for n in range(12):(root/str(n)).write_text('payload')
            s.authorize(authority(s))
        now=[0.0];calls=[];original=os.stat
        def slow(path,*a,**kw):
            if kw.get('dir_fd') is not None and not kw.get('follow_symlinks',True):
                calls.append(str(path));now[0]+=1
            return original(path,*a,**kw)
        monkeypatch.setattr(payload.time,'monotonic',lambda:now[0])
        monkeypatch.setattr(os,'stat',slow)
        previous=0
        for _ in range(8):
            with closing(scope(sandbox,lease)) as s:
                before=now[0]
                result=s.retire(max_seconds=3,max_paths=0,dispose=lambda *v:pytest.fail('unexpected disposal'))
                assert now[0]-before<=3
                assert result['planned_paths']>previous or result['unplanned_roots']==0
                previous=result['planned_paths']
                if not result['unplanned_roots']:break
        else:pytest.fail('same partial frontier repeated')
        assert len(calls)==14 and len(set(calls))==14


def test_reopened_cursor_refuses_directory_mutation(sandbox):
    environment(sandbox)
    with operation(sandbox/'repository') as lease:
        with closing(scope(sandbox,lease)) as s:
            root=stage(s);s.authorize(authority(s))
            s.retire(max_plan_entries=1,max_paths=0)
        (root/'unexpected').write_text('must not silently skip or adopt')
        with closing(scope(sandbox,lease)) as s:
            with pytest.raises(OSError,match='directory changed'):
                s.retire(dispose=lambda *v:pytest.fail('changed directory disposed'))


def test_entry_limit_counts_exclusions_and_zero_budget(sandbox):
    environment(sandbox)
    with operation(sandbox/'repository') as lease, closing(scope(sandbox,lease)) as s:
        root=stage(s);(root/'.staging-candidates').mkdir();s.authorize(authority(s))
        s.retire(max_plan_entries=0,max_paths=0)
        assert s.db.execute('SELECT count(*) FROM scan_cursor').fetchone()[0]==0
        s.retire(max_plan_entries=1,max_paths=0)
        assert s.db.execute('SELECT skipped FROM scan_cursor').fetchone()[0]==1
        calls=[];s.retire(dispose=lambda p,d:calls.append(p))
        assert calls==[root/'payload']


def test_cursor_survives_fresh_process(sandbox):
    environment(sandbox)
    with operation(sandbox/'repository') as lease, closing(scope(sandbox,lease)) as s:
        root=stage(s)
        _buffer_crossing_entries(root, b"bytes")
        s.authorize(authority(s));s.retire(max_plan_entries=600,max_paths=0)
        assert s.db.execute("SELECT offset FROM scan_cursor").fetchone()[0] != 0
        before={r[0] for r in s.db.execute('SELECT path FROM paths')}
    code='''
import os,sys
from pathlib import Path
from contextlib import closing
from lattice.payload_scratch import PayloadScratch
from lattice.repository_operation import operation
h=Path(sys.argv[1])
def refuse(*a,**k):raise AssertionError('physical disposal prohibited')
os.unlink=os.rmdir=refuse
with operation(h/'repository') as lease, closing(PayloadScratch(h/'repository',h/'control','backup-job',{'request':'planted-request'},lease)) as s:
    result=s.retire(max_paths=0,max_plan_entries=10)
    assert result['planned_paths']==611, result
'''
    result=subprocess.run([sys.executable,'-B','-c',code,str(sandbox)],capture_output=True,text=True)
    assert result.returncode==0,result.stdout+result.stderr
    with operation(sandbox/'repository') as lease, closing(scope(sandbox,lease)) as s:
        after={r[0] for r in s.db.execute('SELECT path FROM paths')}
        assert before<after and len(after-before)==10


def test_interruption_keeps_atomic_completed_frontier(sandbox,monkeypatch):
    environment(sandbox)
    with operation(sandbox/'repository') as lease:
        with closing(scope(sandbox,lease)) as s:
            root=stage(s)
            for n in range(300):(root/str(n)).write_text('payload')
            s.authorize(authority(s))
        original=os.stat;seen=[]
        def interrupt(path,*a,**kw):
            if kw.get('dir_fd') is not None and not kw.get('follow_symlinks',True):
                seen.append(str(path))
                if len(seen)==261:raise RuntimeError('interrupted active batch')
            return original(path,*a,**kw)
        with monkeypatch.context() as guard:
            guard.setattr(os,'stat',interrupt)
            with closing(scope(sandbox,lease)) as s:
                with pytest.raises(RuntimeError,match='active batch'):
                    s.retire(max_paths=0)
        with closing(scope(sandbox,lease)) as s:
            committed={r[0] for r in s.db.execute('SELECT path FROM paths WHERE directory=0')}
            assert len(committed)==256
            observed=[]
            def observe(path,*a,**kw):
                if kw.get('dir_fd') is not None and not kw.get('follow_symlinks',True):observed.append(str(path))
                return original(path,*a,**kw)
            with monkeypatch.context() as guard:
                guard.setattr(os,'stat',observe)
                assert s.retire(max_paths=0)['unplanned_roots']==0
            assert len(observed)==45
            assert not {Path(p).name for p in committed}.intersection(observed)
            assert s.status()['planned_paths']==302
