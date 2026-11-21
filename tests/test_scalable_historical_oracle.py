"""False producer claims must fail against independent original byte authority."""
import hashlib
import json
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from ops.historical_custody.scalable.code import catalogue as c
from ops.historical_custody.scalable.code import verify_history as v
from test_scalable_historical_catalogue import fixture,sha


def setup(tmp_path):
    source,rows=fixture(tmp_path)
    work=tmp_path/'work';work.mkdir()
    plan={'source':str(source),'manifest':{'sha256':sha(source/'snapshot.json')},
          'inventory':{'sha256':sha(source/'inventory.jsonl')}}
    (work/'plan.json').write_text(json.dumps(plan,sort_keys=True))
    with c.Catalogue(work/'catalogue',source,sha(work/'plan.json')) as index:
        index.scan()
    value={'contract_version':'LatticeHistoricalInventory/2.0','source':str(source),
           'plan_sha256':sha(work/'plan.json'),'catalogue':{}}
    (work/'inventory.json').write_text(json.dumps(value))
    rebind(work)
    restored=tmp_path/'restored';shutil.copytree(source,restored)
    return source,work,restored,rows


def rebind(work):
    path=work/'inventory.json';value=json.loads(path.read_bytes())
    index=work/'catalogue/index.sqlite'
    value['catalogue']={'ref':str(index),'sha256':sha(index),'byte_count':index.stat().st_size}
    path.write_text(json.dumps(value,sort_keys=True))


@pytest.mark.oracle
def test_independent_original_and_restored_files_and_sqlite(tmp_path):
    source,work,restored,rows=setup(tmp_path)
    original=sha(source/'lattice.sqlite3.gz')
    result=v.compare(restored,work/'inventory.json')
    assert result['files']==len(rows)+2
    assert result['entries']==len(rows)+4
    with sqlite3.connect(result['checkpoint']) as db:
        completed=db.execute("SELECT value FROM meta WHERE key='complete'").fetchone()
        assert completed and json.loads(completed[0]) is True
        assert db.execute("SELECT count(*) FROM seen WHERE kind='file'").fetchone()==(len(rows)+2,)
    assert v.compare(source,work/'inventory.json',purpose='original')['files']==len(rows)+2
    decoded=tmp_path/'decoded.sqlite'
    report=v.database(restored,decoded)
    with sqlite3.connect(decoded) as db:
        assert db.execute('SELECT value FROM original').fetchall()==[('retained independent truth',)]
    header=json.loads((source/'snapshot.json').read_bytes())
    assert report['decoded_sha256']==header['database']['sha256'] and report['integrity']=='ok'
    assert sha(source/'lattice.sqlite3.gz')==original==sha(restored/'lattice.sqlite3.gz')


@pytest.mark.contract
@pytest.mark.parametrize('fault',['missing-proof','false-sha','false-mode','renamed-proof'])
def test_rebound_producer_omissions_and_substitutions_are_rejected(tmp_path,fault):
    _,work,restored,_=setup(tmp_path)
    index=work/'catalogue/index.sqlite';relative='blobs/file-000000'
    with sqlite3.connect(index) as db:
        if fault=='missing-proof':db.execute('DELETE FROM observed WHERE path=?',(relative,))
        elif fault=='false-mode':db.execute('UPDATE observed SET mode=0 WHERE path=?',(relative,))
        elif fault=='renamed-proof':
            db.execute('UPDATE observed SET path=? WHERE path=?',('fabricated-file',relative))
            (restored/relative).rename(restored/'fabricated-file')
        else:
            target=restored/relative;raw=b'X'*target.stat().st_size;target.write_bytes(raw)
            db.execute('UPDATE observed SET sha256=? WHERE path=?',(hashlib.sha256(raw).hexdigest(),relative))
    rebind(work)  # Isolate semantic authority, not just a stale outer hash.
    with pytest.raises(ValueError,match='original byte authority'):
        v.compare(restored,work/'inventory.json')


@pytest.mark.contract
@pytest.mark.parametrize('fault',['missing','extra','same-size-corruption','mode','symlink'])
def test_actual_restored_tree_faults_are_rejected(tmp_path,fault):
    _,work,restored,_=setup(tmp_path)
    path=restored/'blobs/file-000000'
    if fault=='missing':path.rename(tmp_path/'held-original')
    elif fault=='extra':(restored/'unaccounted').write_bytes(b'unique')
    elif fault=='mode':path.chmod(0o444)
    elif fault=='symlink':(restored/'redirect').symlink_to(tmp_path/'original.sqlite')
    else:path.write_bytes(bytes([n^1 for n in path.read_bytes()]))
    with pytest.raises(ValueError):v.compare(restored,work/'inventory.json')


@pytest.mark.regression
def test_independent_cache_replaces_a_killed_operator_without_rehashing_completed_files(tmp_path,monkeypatch):
    _,work,restored,_=setup(tmp_path)
    script="import os,sys\nfrom pathlib import Path\nfrom ops.historical_custody.scalable.code import verify_history as v\nroot,inventory=map(Path,sys.argv[1:]);v.CHECKPOINT_ENTRIES=3\noriginal=v.digest;count=0\ndef stop(path):\n    global count\n    if Path(path).parent==root/'blobs':\n        count+=1\n        if count==3:os._exit(37)\n    return original(path)\nv.digest=stop\nv.compare(root,inventory)\n"
    result=subprocess.run([sys.executable,'-B','-c',script,str(restored),str(work/'inventory.json')],capture_output=True,text=True,timeout=20)
    assert result.returncode==37,result.stderr
    proof=next((work/'comparisons').glob('*/verify.sqlite'))
    with sqlite3.connect(proof) as db:
        completed={r[0] for r in db.execute("SELECT path FROM seen WHERE kind='file' AND path LIKE 'blobs/%'")}
    assert completed
    original,hashed=v.digest,set()
    def observe(path):
        if Path(path).parent==restored/'blobs':hashed.add(Path(path).relative_to(restored).as_posix())
        return original(path)
    monkeypatch.setattr(v,'digest',observe)
    assert v.compare(restored,work/'inventory.json')['files']==11
    assert not completed.intersection(hashed)


@pytest.mark.regression
def test_existing_wrong_decoded_database_is_preserved(tmp_path):
    _,_,restored,_=setup(tmp_path)
    decoded=tmp_path/'decoded.sqlite';decoded.write_bytes(b'foreign useful bytes')
    with pytest.raises(ValueError,match='foreign or incomplete'):v.database(restored,decoded)
    assert decoded.read_bytes()==b'foreign useful bytes'
