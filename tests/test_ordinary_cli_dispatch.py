"""Outer CLI -> embedded wrapper program -> ordinary managed operator boundary."""
from pathlib import Path
import runpy
import sys
from types import SimpleNamespace

import pytest

from test_ordinary_managed_launcher import route, wrapper, start
from lattice import cli, launchd_backup as launchd

ROOT=Path(__file__).resolve().parents[1]


@pytest.mark.parametrize('resume',[False,True])
def test_outer_cli_embedded_wrapper_reaches_managed_ordinary_route(route,capsys,monkeypatch,resume):
    r=route
    if resume:
        job=start(r,capsys)['job_id']
        def recover(*a,**kwargs):
            assert kwargs['dependencies'].qualification==r.reference
            raise RuntimeError('outer cli reached managed recovery')
        monkeypatch.setattr('lattice.recovered_quiescence.recover_before_dispatch',recover)
    else:
        job=None
        original=launchd.LaunchdAdapter.launch
        def stop(*a,**kwargs):
            original(*a,**kwargs)
            raise RuntimeError('outer cli reached managed handoff')
        monkeypatch.setattr(launchd.LaunchdAdapter,'launch',stop)
    module=wrapper(monkeypatch,r)
    scheduled=r.tmp/'scheduled';scheduled.mkdir()
    (scheduled/'lattice_backup.py').write_bytes((ROOT/'ops/lattice_backup.py').read_bytes())
    (scheduled/'storage.py').write_bytes((ROOT/'tests/fixtures/scheduled_storage/storage.py').read_bytes())
    selected=SimpleNamespace(runtime=ROOT,home=scheduled,configuration=r.path,operator=r.config)
    monkeypatch.setattr('lattice.scheduled_settings.resolve',lambda *a,**k:selected)
    calls=[]
    def in_process(command,**kwargs):
        assert command[:4]==[str(ROOT/'.venv/bin/python'),'-B','-c',command[3]]
        assert kwargs['cwd']==ROOT
        assert command[4]==str(scheduled)
        assert command[command.index('--operator-config')+1]==str(r.path)
        assert ('--resume-job' in command)==resume
        calls.append(command)
        # Process creation/loading alone is substituted. Execute the actual CLI
        # program and real wrapper.main with its explicit storage/census double.
        with monkeypatch.context() as context:
            context.setattr(sys,'argv',['-c',*command[4:]])
            def loaded(path):
                assert Path(path)==scheduled/'lattice_backup.py'
                return {'main':module.main}
            context.setattr(runpy,'run_path',loaded)
            exec(compile(command[3],'<ordinary-cli-wrapper-program>','exec'),{'__name__':'__main__'})
        pytest.fail('native dispatch unexpectedly completed')
    monkeypatch.setattr(cli.subprocess,'run',in_process)
    argv=['backup','--runtime',str(ROOT),'--json']
    if resume:argv+=['--resume-job',job]
    with pytest.raises(SystemExit) as exit:
        cli.main(argv)
    assert exit.value.code==1
    assert ('outer cli reached managed recovery' if resume else 'outer cli reached managed handoff') in capsys.readouterr().err
    assert len(calls)==1 and r.calls
