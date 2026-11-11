"""Independent restored-tree oracle; never accepts a backup success as proof."""
from __future__ import annotations

import gzip
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import time


def digest(path):
    result=hashlib.sha256()
    with Path(path).open('rb') as stream:
        while block:=stream.read(1024**2):
            result.update(block)
    return result.hexdigest()


def compare(root, inventory, *, partial=False):
    """Second implementation, independent of checkpoint_inventory/hash reuse."""
    root=Path(root)
    if root.resolve()!=root or not root.is_dir():
        raise ValueError('independent tree is absent or redirected')
    document=json.loads(Path(inventory).read_text())
    expected=document['entries']
    seen=set()
    for directory,dirs,files in os.walk(root,followlinks=False,onerror=lambda e:(_ for _ in ()).throw(e)):
        for name in [*dirs,*files]:
            p=Path(directory)/name
            key=p.relative_to(root).as_posix()
            info=p.lstat()
            row=expected.get(key)
            if row is None or stat.S_ISLNK(info.st_mode):
                raise ValueError('foreign/redirected restored entry: '+key)
            kind='file' if stat.S_ISREG(info.st_mode) else 'directory' if stat.S_ISDIR(info.st_mode) else 'unsupported'
            if row['kind']!=kind or stat.S_IMODE(info.st_mode)!=row['mode']:
                raise ValueError('independent kind/mode mismatch: '+key)
            if kind=='file':
                if info.st_nlink!=1 or info.st_size!=row['bytes'] or digest(p)!=row['sha256']:
                    raise ValueError('independent byte identity mismatch: '+key)
                after=p.lstat()
                if (info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns)!=(after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns):
                    raise ValueError('file changed during independent comparison')
            seen.add(key)
    if not partial and seen!=set(expected):
        raise ValueError('independent complete membership differs')
    return {'files':sum(r['kind']=='file' for r in expected.values()),
            'bytes':sum(r.get('bytes',0) for r in expected.values()),'entries':len(seen)}


def database(restored, destination):
    """Bounded decode retains the exact logical image as useful validation evidence.

    Compressed historical bytes remain in custody. Sidecars are preserved as
    literal inventory members; this Backup/4 descriptor defines a sealed DB.
    """
    header=json.loads((restored/'snapshot.json').read_text())
    db=header['database']
    if header['contract_version']!='LatticeBackup/4.0' or db['path']!='lattice.sqlite3.gz' or db['encoding']!='gzip':
        raise ValueError('independent SQLite descriptor differs')
    target=Path(destination)
    if target.exists():
        if target.is_symlink() or target.stat().st_size!=db['byte_count'] or digest(target)!=db['sha256']:
            raise ValueError('retained decoded image is foreign or incomplete; preserve and use new validation unit')
    else:
        h=hashlib.sha256();count=0
        with gzip.open(restored/db['path'],'rb') as inp,target.open('xb') as out:
            while block:=inp.read(min(1024**2,db['byte_count']-count+1)):
                count+=len(block)
                if count>db['byte_count']:
                    raise ValueError('decoded database exceeds exact descriptor')
                h.update(block);out.write(block)
            out.flush();os.fsync(out.fileno())
        if count!=db['byte_count'] or h.hexdigest()!=db['sha256']:
            raise ValueError('independent decoded SQLite identity differs')
    connection=sqlite3.connect(target.as_uri()+'?mode=ro&immutable=1',uri=True)
    try:
        if connection.execute('PRAGMA integrity_check').fetchall()!=[('ok',)]:
            raise ValueError('independent SQLite integrity failed')
        schema=connection.execute('SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name').fetchall()
        if not schema:
            raise ValueError('empty SQLite schema')
    finally:
        connection.close()
    return {'decoded_bytes':db['byte_count'],'decoded_sha256':db['sha256'],'integrity':'ok'}


def receipt(work,p):
    report=json.loads((work/'validation.json').read_text())
    archive=json.loads((work/'archive.json').read_text())
    env=report.get('generated_object',{})
    plan=json.loads((work/'plan.json').read_text())
    if (report.get('plan_sha256')!=digest(work/'plan.json')
        or report.get('inventory_sha256')!=digest(work/'inventory.json')
        or report.get('archive_sha256')!=digest(work/'archive.json')
        or report.get('source')!=p['source'] or report.get('repository')!=p['repository']
        or report.get('snapshot')!=archive.get('snapshot')
        or env.get('role')!='attestation' or env.get('result')!='pass'
        or env.get('binding')!={'artifact_id':plan['generated_object']['artifact_id'],'sha256':digest(work/'plan.json')}
        or report.get('original_retirement_authorized') is not False):
        raise ValueError('false or mismatched independent replacement receipt')
    return report


def validate(work,source,restored):
    # Import publication formatting only. File enumeration, hashing, SQLite
    # decoding and expected byte authority above do not call the producer.
    import history
    plan=json.loads((work/'plan.json').read_text())
    archive=json.loads((work/'archive.json').read_text())
    inv=work/'inventory.json'
    inventory=json.loads(inv.read_text())
    if inventory['plan_sha256']!=digest(work/'plan.json') or archive['plan_sha256']!=digest(work/'plan.json') or archive['inventory_sha256']!=digest(inv):
        raise ValueError('independent input binding differs')
    # Re-derive file claims from the original retained inventory, rather than
    # treating producer inventory.json as the only expected-byte authority.
    header=json.loads((restored/'snapshot.json').read_text())
    if digest(restored/'snapshot.json')!=plan['manifest']['sha256'] or digest(restored/'inventory.jsonl')!=plan['inventory']['sha256']:
        raise ValueError('original manifest/inventory bytes differ')
    declared={}
    with (restored/'inventory.jsonl').open() as stream:
        for line in stream:
            row=json.loads(line)
            if row['path'] in declared:
                raise ValueError('duplicate original declaration')
            declared[row['path']]=row
    files={k:v for k,v in inventory['entries'].items() if v['kind']=='file' and k not in {'snapshot.json','inventory.jsonl'}}
    if set(files)!=set(declared) or len(files)!=header['inventory']['item_count']:
        raise ValueError('producer omitted original bytes')
    for k,v in files.items():
        if (v['bytes'],v['sha256'],v['mode'])!=(declared[k]['byte_count'],declared[k]['sha256'],declared[k]['mode']):
            raise ValueError('producer altered original byte authority')
    restored_result=compare(restored,inv)
    source_result=compare(source,inv)
    history.no_consumers(source)
    # Decode is an independently restartable subunit; an interrupted file is
    # preserved and a new numbered attempt is used, never silently deleted.
    candidates=list(work.glob('decoded-*.sqlite3'))
    complete=next((p for p in candidates if p.stat().st_size==header['database']['byte_count'] and digest(p)==header['database']['sha256']),None)
    decoded=complete or work/f'decoded-{time.strftime("%Y%m%dT%H%M%S")}-{os.getpid()}.sqlite3'
    db=database(restored,decoded)
    report={'source':str(source),'repository':plan['repository'],'snapshot':archive['snapshot'],
            'plan_sha256':digest(work/'plan.json'),'inventory_sha256':digest(inv),'archive_sha256':digest(work/'archive.json'),
            'restored':str(restored),'restored_comparison':restored_result,'original_comparison':source_result,
            'sqlite':db,'decoded_evidence':str(decoded),'original_retirement_authorized':False,
            'restoration_command':[plan['python']['ref'],'-I','-B',str(history.HERE/'history.py'),'rehydrate','--work',str(work),'--plan-sha256',digest(work/'plan.json'),'--target','NEW_RAW_TARGET'],
            'retirement_condition':'parent validates supported address restoration and all consumer/protection exclusions, then exact-path retirement only'}
    report['generated_object']=history.envelope('lattice-historical-custody-validation',str(source),
        [history.binding(inv),history.binding(work/'archive.json'),history.binding(Path(__file__))],
        binding={'artifact_id':plan['generated_object']['artifact_id'],'sha256':digest(work/'plan.json')})
    history.ev.atomic_json(work/'validation.json',report)
    history.ev.atomic_json(work/'address.json',{'original_address':str(source),'operation':str(work),
        'validation_sha256':digest(work/'validation.json'),'restore_command':report['restoration_command'],
        'generated_object':history.envelope('lattice-historical-address',str(source),[history.binding(work/'validation.json')])})
    return report
