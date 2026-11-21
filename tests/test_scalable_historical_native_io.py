"""Real bounded subprocesses; no credentials, repository, model or host service."""
import json
import os
from pathlib import Path
import sys

import pytest

from ops.historical_custody.scalable.code import native_io as io


def command(tmp_path, script, **options):
    return io.run(sys.executable,['-B','-c',script],tmp_path/'native.raw',**options)


@pytest.mark.contract
def test_stream_retains_exact_raw_bytes_and_only_bounded_terminal_events(tmp_path):
    events=[{'message_type':'status','files_done':i} for i in range(200)]
    events += [{'message_type':'error','message':str(i)} for i in range(30)]
    events += [{'message_type':'summary','files_done':200}]
    raw=''.join(json.dumps(e)+'\n' for e in events)
    seen=[]
    result,output=command(tmp_path,'import sys;sys.stdout.write('+repr(raw)+')',stream=True,on_progress=lambda e:seen.append(e['files_done']))
    assert result['exit']==0 and result['refusal'] is None and result['output_complete']
    assert (tmp_path/'native.raw').read_bytes()==raw.encode()
    assert (tmp_path/'native.raw').stat().st_mode&0o777==0o600
    assert seen==list(range(200))
    assert len(output.splitlines())==16
    assert json.loads(output.splitlines()[-1])==events[-1]


@pytest.mark.contract
def test_zero_exit_invalid_metadata_is_visible_and_raw_bytes_survive(tmp_path):
    result,output=command(tmp_path,"import os;os.write(1,bytes([255]))")
    assert result['exit']==0 and result['refusal'] and 'UTF-8' in result['refusal']
    assert output=='' and result['output_complete']
    assert (tmp_path/'native.raw').read_bytes()==bytes([255])


@pytest.mark.contract
@pytest.mark.parametrize('options,diagnostic',[
    ({'output_bytes':1024,'stream':True},'output byte ceiling'),
    ({'metadata_bytes':1024},'metadata byte ceiling'),
    ({'stream':True},'line byte ceiling'),
])
def test_output_overflow_refuses_without_successful_partial_metadata(tmp_path,options,diagnostic):
    result,_=command(tmp_path,"import os;os.write(1,b'x'*100000)",**options)
    assert diagnostic in result['refusal'] and not result['output_complete']
    assert 0<result['output_bytes']<=io.OUTPUT_BYTES+65536
    assert (tmp_path/'native.raw').stat().st_size==result['output_bytes']


@pytest.mark.contract
def test_stall_stops_and_reaps_only_the_owned_child(tmp_path):
    result,_=command(tmp_path,'import time;time.sleep(3)',stream=True,stall_seconds=.02)
    assert 'stall deadline' in result['refusal'] and not result['output_complete']
    assert result['exit'] is not None


@pytest.mark.contract
def test_native_child_inherits_explicit_lease_descriptor(tmp_path):
    lease=tmp_path/'lease';lease.write_bytes(b'owned synthetic lease')
    with lease.open('rb') as stream:
        script='import os;print(os.pread('+str(stream.fileno())+',64,0).decode())'
        result,output=command(tmp_path,script,descriptors=(stream.fileno(),))
    assert result['exit']==0 and result['refusal'] is None
    assert output=='owned synthetic lease\n'


@pytest.mark.contract
@pytest.mark.parametrize('timeout',[0,float('inf'),float('nan'),True])
def test_invalid_deadline_refuses_before_process_or_output(tmp_path,timeout):
    with pytest.raises(ValueError,match='finite native deadlines'):
        command(tmp_path,'pass',timeout=timeout)
    assert not (tmp_path/'native.raw').exists()
