"""Assembly boundaries for the new helper; production histories stay untouched."""
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from test_scalable_historical_catalogue import fixture,sha
from test_scalable_historical_oracle import setup
from ops.historical_custody.scalable.code import verify_history as oracle

CODE=Path(__file__).resolve().parents[1]/'ops/historical_custody/scalable/code'


def run(script,*arguments):
    compile(script,'synthetic-assembly-case','exec')
    result=subprocess.run([sys.executable,'-B','-c',"import sys;sys.path.insert(0,"+repr(str(CODE))+");import history as h\n"+script,*map(str,arguments)],capture_output=True,text=True,timeout=120)
    assert result.returncode==0,result.stdout+result.stderr
    return result.stdout


@pytest.mark.contract
def test_prepared_plan_resumes_published_inventory_without_rebinding(tmp_path):
    source,_=fixture(tmp_path)
    repo=tmp_path/'repository';repo.mkdir();(repo/'config').write_bytes(b'synthetic config binding only')
    run("""from pathlib import Path
import shutil
source,work,repo=map(Path,sys.argv[1:])
p=h.prepare(source,work,repo,shutil.which('restic'))
assert h.load(work)==p
h.inventory(work,p)
before=(work/'inventory.json').read_bytes();index=h.ev.sha256(work/'catalogue/index.sqlite')
h.inventory(work,p)
assert (work/'inventory.json').read_bytes()==before
assert h.ev.sha256(work/'catalogue/index.sqlite')==index
assert h.load(work)==p
assert p['peak_incremental_bytes']>6*p['catalogue_bytes']
""",source,tmp_path/'work',repo)


@pytest.mark.contract
def test_actual_native_consumer_census_refuses_open_file_and_accepts_closed(tmp_path):
    source,_=fixture(tmp_path)
    work=tmp_path/'work';work.mkdir();(work/'plan.json').write_bytes(b'{}')
    run("""from pathlib import Path
import shutil
source,work=map(Path,sys.argv[1:]);plan={'operation':str(work),'open_file_tool':h.binding(Path(shutil.which('lsof')).resolve())}
with (source/'lattice.sqlite3.gz').open('rb') as reader:
    try:h.no_consumers(source,plan=plan)
    except ValueError as error:assert 'consumer or unavailable' in str(error)
    else:raise AssertionError('open source consumer was accepted')
h.no_consumers(source,plan=plan)
assert len(list(work.glob('census-*-result.json')))==2
""",source,work)


@pytest.mark.contract
def test_zero_exit_native_protocol_refusal_cannot_complete_helper_stage(tmp_path):
    work=tmp_path/'work';work.mkdir();(work/'plan.json').write_bytes(b'{}')
    run("""from pathlib import Path
work=Path(sys.argv[1])
def native(executable,args,output,**options):
    output.write_bytes(b'raw refused bytes')
    return {'exit':0,'refusal':'planted protocol refusal','output':str(output),'args':[executable,*args]},''
h.native_io.run=native
try:h.call(work,{'repository':'synthetic','restic':{'ref':'never-executed'}},['restore'],stream=True)
except ValueError:pass
else:raise AssertionError('refused native result was accepted')
state=h.json.loads((work/'status.json').read_bytes())
assert state['native_state']=='failed' and state['native_final']['state']=='failed'
assert next(work.glob('native-*.jsonl')).read_bytes()==b'raw refused bytes'
""",work)


@pytest.mark.contract
@pytest.mark.parametrize('fault',['namespace','kind','symlink','hardlink'])
def test_partial_restore_admission_preserves_foreign_data(tmp_path,fault):
    source,work,_,_=setup(tmp_path)
    target=tmp_path/'partial';target.mkdir()
    prefix=Path(str(source).lstrip('/'));root=target/prefix;root.mkdir(parents=True)
    if fault=='namespace':(target/'foreign').write_bytes(b'unique')
    elif fault=='kind':(root/'blobs').write_bytes(b'unique')
    elif fault=='symlink':(root/'blobs').symlink_to(source/'blobs',target_is_directory=True)
    else:
        (root/'blobs').mkdir();os.link(source/'blobs/file-000000',root/'blobs/file-000000')
    with pytest.raises(ValueError):oracle.admit_partial(target,prefix,work/'inventory.json','.owner')
    assert (source/'snapshot.json').exists()
    if fault=='namespace':assert (target/'foreign').read_bytes()==b'unique'
    if fault=='kind':assert (root/'blobs').read_bytes()==b'unique'


@pytest.mark.contract
def test_known_partial_files_are_repairable_but_not_claimed_complete(tmp_path):
    source,work,_,_=setup(tmp_path)
    target=tmp_path/'partial';prefix=Path(str(source).lstrip('/'))
    root=target/prefix;(root/'blobs').mkdir(parents=True)
    (root/'blobs/file-000000').write_bytes(b'incomplete')
    oracle.admit_partial(target,prefix,work/'inventory.json','.owner')
    for name in ('snapshot.json','inventory.jsonl','lattice.sqlite3.gz'):
        shutil.copy2(source/name,root/name)
    with pytest.raises(ValueError):oracle.compare(root,work/'inventory.json')


@pytest.mark.regression
def test_completed_native_readback_and_lost_ack_do_not_repeat_restore(tmp_path):
    source,work,_,_=setup(tmp_path)
    plan=json.loads((work/'plan.json').read_bytes())
    repo=tmp_path/'repository';repo.mkdir()
    plan.update(repository=str(repo),restic={'ref':'synthetic-native-adapter'})
    (work/'plan.json').write_text(json.dumps(plan,sort_keys=True))
    # Refresh the small descriptor's outer plan binding; original source and
    # producer file proofs remain unchanged. This fixture does not call load.
    inventory=json.loads((work/'inventory.json').read_bytes())
    inventory['plan_sha256']=sha(work/'plan.json')
    (work/'inventory.json').write_text(json.dumps(inventory,sort_keys=True))
    archive={'source':str(source),'repository':str(repo),'snapshot':'a'*64,
             'plan_sha256':sha(work/'plan.json'),'inventory_sha256':sha(work/'inventory.json')}
    (work/'archive.json').write_text(json.dumps(archive))
    run("""from pathlib import Path
import shutil
import verify_history as oracle
source,work,target=map(Path,sys.argv[1:])
p=h.json.loads((work/'plan.json').read_bytes());restores=0
snapshot='a'*64;tag='lattice-historical-unit:'+h.ev.sha256(work/'plan.json')
def native(executable,args,output,**options):
    global restores
    if 'snapshots' in args:
        text=h.json.dumps([{'id':snapshot,'paths':[str(source)],'tags':[tag]}])
    else:
        assert 'restore' in args
        restores+=1
        shutil.copytree(source,target/source.relative_to('/'),dirs_exist_ok=True)
        text=h.json.dumps({'message_type':'summary','total_files':11})+chr(10)
    output.write_text(text)
    return {'exit':0,'refusal':None,'output':str(output),'args':[executable,*args]},text
h.native_io.run=native
first=h.restore_raw(work,p,target)
assert oracle.compare(first,work/'inventory.json')['files']==11
assert h.restore_raw(work,p,target)==first and restores==1, 'completed native restore repeated'
ack=work/('readback-'+h.hashlib.sha256(h.os.fsencode(target)).hexdigest()+'.json')
ack.unlink()  # Synthetic lost acknowledgement; retained native result survives.
assert h.restore_raw(work,p,target)==first and restores==1, 'completed native restore repeated'
assert ack.exists()
""",source,work,tmp_path/'raw')
