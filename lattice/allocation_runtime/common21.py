"""Small bindings over existing native helpers; no signaling or storage engine."""
from contextlib import contextmanager
from pathlib import Path
import json
import os
import time
import uuid
from .boundary20 import require, plain, private, digest, save_new
ROOT=Path(__file__).resolve().parent
WORK=Path('/Users/rian/AXISVI/axis/chariots/lattice/dev/maintenance-execution-20261026T023222')
EVIDENCE=WORK/'worker-rss-repair/evidence'
SOURCE=WORK.parents[1]


def read(path):
    return json.loads(Path(path).read_bytes())


def event(home, phase, **value):
    path=Path(home)/'events.jsonl'
    with path.open('a') as stream:
        stream.write(json.dumps(dict(phase=phase,at=time.strftime('%Y%m%dT%H%M%S'),**value),sort_keys=True)+'\n')
        stream.flush();os.fsync(stream.fileno())


@contextmanager
def timed(home, phase):
    start=time.monotonic();event(home,phase+'-start')
    try:
        yield
    except BaseException as error:
        event(home,phase+'-failed',seconds=time.monotonic()-start,type=type(error).__name__,message=str(error))
        raise
    else:
        event(home,phase+'-complete',seconds=time.monotonic()-start)


def envelope(kind, subject, paths):
    return dict(contract_version=1,role='canonical',kind=kind,schema=dict(name=kind,version=1),
        artifact_id='artifact:'+str(uuid.uuid4()),generated_at=time.strftime('%Y%m%dT%H%M%S'),
        producer=dict(name='rehearsal22',version='1.0.0'),subject=str(subject),
        sources=[dict(ref=str(p),revision=None,sha256=digest(p)) for p in paths])


def verify_files(files):
    for path, expected in files.items():
        require(digest(path)==expected,'bound input drift: '+path)
