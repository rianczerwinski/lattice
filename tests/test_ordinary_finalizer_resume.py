"""Source-independent finalizer selection through ordinary resume."""
import os
import pytest
from test_ordinary_managed_launcher import route, start
from lattice import backup_operator as operator, backup_worker as worker
from lattice.native_settlement import source


def test_ordinary_finalizer_resume_keeps_original_request_without_source_read(route,capsys,monkeypatch):
    r=route;job=start(r,capsys)['job_id'];_,home,attempt=r.calls[0]
    worker._atomic(attempt/'finalizer-intent.json',dict(request=source(home/'request.json')[0],
        attempt_id=attempt.name,qualification=r.reference))
    before=(home/'request.json').read_bytes()
    r.root.rename(r.root.with_name('source-now-unavailable'))
    seen=[]
    def resume(actual,identifier):
        assert actual==home and identifier==attempt.name
        assert worker._read(attempt/'finalizer-intent.json')['qualification']==r.reference
        assert not r.root.exists()
        seen.append(identifier)
        return dict(state='synthetic-stop-before-native-finalizer',redispatched=False)
    monkeypatch.setattr('lattice.backup_finalization.resume_finalizer',resume)
    monkeypatch.setattr('lattice.recovered_quiescence.recover_before_dispatch',
        lambda *a,**k:pytest.fail('capture recovery selected instead of finalizer'))
    assert operator.main(['resume','--control-root',str(home.parent),'--job',job,
        '--lease-fd',str(r.fd)])==0
    assert seen==[attempt.name] and len(r.calls)==1
    assert (home/'request.json').read_bytes()==before
