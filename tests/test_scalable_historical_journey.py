"""Restart metadata seams; native whole-journey evidence is independently retained."""
import json
from pathlib import Path
import subprocess
import sys

import pytest
from test_scalable_historical_catalogue import fixture

RUNNER=Path(__file__).resolve().with_name('scalable_history_journey.py')


def child(script,*arguments):
    prefix='import runpy,sys\nfrom pathlib import Path\nq=runpy.run_path('+repr(str(RUNNER))+',run_name="qualifier_unit")\n'
    compile(prefix+script,'qualification-restart-regression','exec')
    result=subprocess.run([sys.executable,'-B','-c',prefix+script,*map(str,arguments)],capture_output=True,text=True,timeout=30)
    assert result.returncode==0,result.stdout+result.stderr


@pytest.mark.regression
def test_held_registered_source_uses_retained_plan_not_prepare(tmp_path):
    source,_=fixture(tmp_path)
    child(r"""h=q['h'];oracle=q['oracle']
source,work,repo,held=map(Path,sys.argv[1:])
repo.mkdir();(repo/'config').write_bytes(b'fake config for metadata seam only')
plan=h.prepare(source,work,repo,Path(sys.executable).resolve())
original=(work/'plan.json').read_bytes();source.rename(held);seen=[]
def receipt(work,p):
    seen.append((work,p['source']))
    return {'separate_receipt_verification_outside_this_seam':True}
oracle.receipt=receipt
def no_prepare(*args):raise AssertionError('retired source was prepared again')
h.prepare=no_prepare
result=q['first_plan'](work,source,repo,Path(sys.executable),['registered'],held)
assert result==plan and seen==[(work,str(source))]
assert (work/'plan.json').read_bytes()==original
for fault in ('unregistered','replacement-root'):
    if fault=='replacement-root':held.rename(held.with_name('preserved-original'));held.mkdir()
    try:q['first_plan'](work,source,repo,Path(sys.executable),[] if fault=='unregistered' else ['registered'],held)
    except ValueError:pass
    else:raise AssertionError('foreign/unregistered held source accepted')
""",source,tmp_path/'work',tmp_path/'repository',tmp_path/'held')


@pytest.mark.contract
@pytest.mark.parametrize('fault',['none','changed-output','wrong-request','wrong-fixture','failed-native','refused-native'])
def test_acknowledgement_reuse_requires_real_exact_completed_evidence(tmp_path,fault):
    child(r"""h=q['h'];oracle=q['oracle']
import json
home=Path(sys.argv[1]);fault=sys.argv[2]
(home/'request.json').write_text('{}')
arguments=[sys.executable,'-B','-c','print("retained completion")']
result,output=h.native_io.run(arguments[0],arguments[1:],home/'native.raw')
assert result['exit']==0 and result['refusal'] is None
result['output_sha256']=oracle.digest(home/'native.raw')
request={'unit':'installed-native-restore','args':arguments,'fixture_request_sha256':oracle.digest(home/'request.json')}
if fault=='changed-output':(home/'native.raw').write_bytes(b'changed')
if fault=='wrong-request':request['args']=['different request']
if fault=='wrong-fixture':request['fixture_request_sha256']='0'*64
if fault=='failed-native':result['exit']=1
if fault=='refused-native':result['refusal']='explicit protocol refusal'
h.ev.atomic_json(home/'cli-request.json',request);h.ev.atomic_json(home/'cli-result.json',result)
def no_dispatch(*args,**kwargs):raise AssertionError('completed native command was dispatched again')
h.native_io.run=no_dispatch
before=sorted(p.name for p in home.iterdir())
assert q['acknowledged_cli'](home,'installed-native-restore',arguments)==(output if fault=='none' else None)
assert sorted(p.name for p in home.iterdir())==before
""",tmp_path,fault)
