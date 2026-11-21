"""Independent original-inventory and restored-byte authority for scalable custody.

Producer checkpoints are inputs, not the oracle. File declarations are re-read
from the exact original Backup/4 bytes; file hashing and completion state live
in a separate, restartable verifier catalogue.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import time

if __package__:
    from . import initialization as init
else:
    import initialization as init

DOCUMENT_BYTES = 1024**2
LINE_BYTES = 65536
INDEX_BYTES = 2*1024**3
CHECKPOINT_ENTRIES = 128


def exact(path):
    path=Path(path).absolute()
    if path.resolve()!=path:
        raise ValueError('independent input is redirected: '+str(path))
    return path


def identity(path):
    value=exact(path).lstat()
    return [value.st_dev,value.st_ino,value.st_size,value.st_mtime_ns,
            value.st_ctime_ns,stat.S_IMODE(value.st_mode),value.st_nlink]


@contextmanager
def regular(path):
    path=exact(path);before=identity(path)
    if not path.is_file() or path.stat().st_nlink!=1:
        raise ValueError('independent unaliased regular file required')
    with os.fdopen(os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK),'rb') as stream:
        info=os.fstat(stream.fileno())
        if [info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns,stat.S_IMODE(info.st_mode),info.st_nlink]!=before:
            raise ValueError('independent file changed before read')
        yield stream
    if identity(path)!=before:
        raise ValueError('independent file changed during read')


def digest(path):
    result=hashlib.sha256()
    with regular(path) as stream:
        while block:=stream.read(1024**2):result.update(block)
    return result.hexdigest()


def json_value(raw):
    def pairs(items):
        value={}
        for key,item in items:
            if key in value:raise ValueError('duplicate independent JSON field')
            value[key]=item
        return value
    return json.loads(raw,object_pairs_hook=pairs)


def document(path):
    with regular(path) as stream:raw=stream.read(DOCUMENT_BYTES+1)
    if len(raw)>DOCUMENT_BYTES:raise ValueError('independent control document exceeds bound')
    return json_value(raw)


def inventory_inputs(path):
    path=exact(path);value=document(path)
    plan=document(path.parent/'plan.json')
    if (value.get('contract_version')!='LatticeHistoricalInventory/2.0'
        or value.get('plan_sha256')!=digest(path.parent/'plan.json')
        or value.get('source')!=plan['source']):
        raise ValueError('independent inventory/plan binding differs')
    ceiling=plan.get('catalogue_bytes',INDEX_BYTES)
    if type(ceiling) is not int or not 65536<=ceiling<=INDEX_BYTES:
        raise ValueError('independent catalogue byte ceiling differs')
    entry=value['catalogue'];index=exact(entry['ref'])
    if (index!=path.parent/'catalogue/index.sqlite' or index.stat().st_size>ceiling
        or index.stat().st_size!=entry['byte_count'] or digest(index)!=entry['sha256']):
        raise ValueError('independent catalogue bytes differ')
    return value,plan,index


def original_header(root,plan):
    header=document(root/'snapshot.json')
    descriptor=header.get('inventory',{});database=header.get('database',{})
    if (not (root/'inventory.jsonl').is_file() or (root/'inventory.jsonl').stat().st_size>512*1024**2
        or digest(root/'snapshot.json')!=plan['manifest']['sha256']
        or digest(root/'inventory.jsonl')!=plan['inventory']['sha256']
        or header.get('contract_version')!='LatticeBackup/4.0'
        or descriptor.get('path')!='inventory.jsonl' or descriptor.get('encoding')!='canonical-jsonl-v1'
        or descriptor.get('sha256')!=plan['inventory']['sha256']
        or descriptor.get('byte_count')!=(root/'inventory.jsonl').stat().st_size
        or type(descriptor.get('item_count')) is not int or not 1<=descriptor['item_count']<=1_000_000
        or database.get('path')!='lattice.sqlite3.gz' or database.get('encoding')!='gzip'
        or type(database.get('byte_count')) is not int or not 512<=database['byte_count']<2**63
        or not isinstance(database.get('sha256'),str) or not re.fullmatch('[0-9a-f]{64}',database['sha256'])):
        raise ValueError('independent original descriptor differs')
    return header


SCHEMA="""
CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE original(path TEXT PRIMARY KEY,bytes INTEGER,sha256 TEXT,mode INTEGER);
CREATE TABLE seen(path TEXT PRIMARY KEY,kind TEXT,bytes INTEGER,sha256 TEXT,mode INTEGER,token TEXT);
CREATE TABLE pending(path TEXT PRIMARY KEY,done INTEGER DEFAULT 0);
"""


def get(db,key,default=None):
    row=db.execute('SELECT value FROM meta WHERE key=?',(key,)).fetchone()
    return default if row is None else json.loads(row[0])


def put(db,key,value):
    db.execute('INSERT OR REPLACE INTO meta VALUES(?,?)',(key,json.dumps(value,sort_keys=True)))


def import_original(root,header,db):
    if get(db,'authority_complete',False):return
    count,offset=get(db,'authority_count',0),get(db,'authority_offset',0)
    with regular(root/'inventory.jsonl') as stream:
        stream.seek(offset)
        while raw:=stream.readline(LINE_BYTES+1):
            if len(raw)>LINE_BYTES or count>=header['inventory']['item_count']:
                raise ValueError('independent original row bound exceeded')
            value=json_value(raw)
            name=value['path'];size=value['byte_count'];sha=value['sha256'];mode=value['mode']
            if (not isinstance(name,str) or not name or chr(0) in name or len(os.fsencode(name))>4096
                or Path(name).is_absolute() or '..' in Path(name).parts or Path(name).as_posix()!=name
                or name in {'.','snapshot.json','inventory.jsonl'}
                or type(size) is not int or not 0<=size<2**63
                or not isinstance(sha,str) or not re.fullmatch('[0-9a-f]{64}',sha)
                or type(mode) is not int or not 0<=mode<=0o7777):
                raise ValueError('invalid independent original entry')
            try:db.execute('INSERT INTO original VALUES(?,?,?,?)',(name,size,sha,mode))
            except sqlite3.IntegrityError as error:raise ValueError('duplicate original declaration') from error
            count+=1
            if count%CHECKPOINT_ENTRIES==0:
                put(db,'authority_count',count);put(db,'authority_offset',stream.tell());db.commit()
    if count!=header['inventory']['item_count']:raise ValueError('independent original count differs')
    for name in ('snapshot.json','inventory.jsonl'):
        path=root/name
        db.execute('INSERT INTO original VALUES(?,?,?,?)',(name,path.stat().st_size,digest(path),stat.S_IMODE(path.stat().st_mode)))
    put(db,'authority_complete',True);db.commit()


def authority(db,header):
    if not get(db,'authority_complete',False) or db.execute('SELECT count(*) FROM original').fetchone()[0]!=header['inventory']['item_count']+2:
        raise ValueError('independent original population is incomplete')
    missing=db.execute("SELECT o.path FROM original o WHERE NOT EXISTS(SELECT 1 FROM producer.observed p WHERE p.path=o.path AND p.kind='file' AND p.bytes=o.bytes AND p.sha256=o.sha256 AND p.mode=o.mode) LIMIT 1").fetchone()
    extra=db.execute("SELECT p.path FROM producer.observed p WHERE p.kind NOT IN ('file','directory') OR (p.kind='file' AND NOT EXISTS(SELECT 1 FROM original o WHERE o.path=p.path)) LIMIT 1").fetchone()
    if missing or extra:raise ValueError('producer omitted or changed original byte authority')


def compare(root,inventory,*,purpose='comparison',on_checkpoint=None):
    root=exact(root);inventory=exact(inventory)
    value,plan,index=inventory_inputs(inventory)
    header=original_header(root,plan)
    ceiling=plan.get('catalogue_bytes',INDEX_BYTES)
    intent={'index_byte_ceiling':ceiling,'contract_version':'HistoricalIndependentComparison/1.0','root':str(root),
            'root_token':identity(root),'inventory_sha256':digest(inventory),
            'catalogue_sha256':value['catalogue']['sha256'],'purpose':purpose}
    key=hashlib.sha256(json.dumps(intent,sort_keys=True).encode()).hexdigest()
    home=inventory.parent/'comparisons'/key
    if not home.exists():
        with closing(sqlite3.connect(':memory:')) as initial:
            initial.executescript(SCHEMA);put(initial,'intent',intent);initial.commit()
            raw=initial.serialize()
        init.owned_directory(home,intent,files={'verify.sqlite':raw})
    else:init.owned_directory(home,intent)
    path=exact(home/'verify.sqlite')
    if path.stat().st_size>ceiling:raise ValueError('independent index exceeds byte bound')
    with closing(sqlite3.connect(path.as_uri()+'?mode=rw',uri=True)) as db:
        db.execute('PRAGMA synchronous=FULL');db.execute('PRAGMA cache_size=-8192')
        db.execute('PRAGMA temp_store=FILE');db.execute('PRAGMA mmap_size=0')
        db.execute('PRAGMA max_page_count='+str(ceiling//db.execute('PRAGMA page_size').fetchone()[0]))
        db.execute('ATTACH DATABASE ? AS producer',(index.as_uri()+'?mode=ro&immutable=1',))
        db.execute('PRAGMA producer.cache_size=-8192')
        if get(db,'intent')!=intent:raise ValueError('independent comparison binding differs')
        import_original(root,header,db);authority(db,header)
        for relative,saved in db.execute('SELECT path,token FROM seen'):
            if identity(root/relative)!=json.loads(saved):
                raise ValueError('independent completed file/directory changed')
        if not get(db,'started',False):
            db.execute("INSERT INTO pending(path) VALUES('')");put(db,'started',True);db.commit()
        counters=get(db,'counters',{'files':0,'bytes':0,'entries':0})
        active=0
        while row:=db.execute('SELECT path FROM pending WHERE done=0 ORDER BY path LIMIT 1').fetchone():
            directory=exact(root/row[0]);before=identity(directory)
            with os.scandir(directory) as members:
                for item in members:
                    member=exact(item.path);relative=member.relative_to(root).as_posix()
                    info=member.lstat();saved=identity(member)
                    previous=db.execute('SELECT token FROM seen WHERE path=?',(relative,)).fetchone()
                    if previous:
                        if json.loads(previous[0])!=saved:raise ValueError('independent pending tree changed')
                        continue
                    expected=db.execute('SELECT kind,bytes,sha256,mode FROM producer.observed WHERE path=?',(relative,)).fetchone()
                    kind='file' if stat.S_ISREG(info.st_mode) else 'directory' if stat.S_ISDIR(info.st_mode) else 'unsupported'
                    if expected is None or expected[0]!=kind or expected[3]!=stat.S_IMODE(info.st_mode):
                        raise ValueError('independent kind/mode/membership mismatch: '+relative)
                    sha=None;size=0
                    if kind=='file':
                        if info.st_nlink!=1 or info.st_size!=expected[1]:
                            raise ValueError('independent size/link mismatch: '+relative)
                        size=info.st_size;sha=digest(member)
                        if info.st_nlink!=1 or (size,sha)!=expected[1:3]:
                            raise ValueError('independent byte identity mismatch: '+relative)
                        counters['files']+=1;counters['bytes']+=size
                    else:db.execute('INSERT INTO pending(path) VALUES(?)',(relative,))
                    if identity(member)!=saved:raise ValueError('independent file changed while verifying')
                    db.execute('INSERT INTO seen VALUES(?,?,?,?,?,?)',(relative,kind,size,sha,stat.S_IMODE(info.st_mode),json.dumps(saved)))
                    counters['entries']+=1;active+=1
                    if counters['entries']>2*(header['inventory']['item_count']+2)+1024:
                        raise ValueError('independent metadata population exceeds bound')
                    if active%CHECKPOINT_ENTRIES==0:
                        put(db,'counters',counters);db.commit()
                        if on_checkpoint:on_checkpoint({**counters,'phase':'independent-files','checkpoint':str(path)})
            if identity(directory)!=before:raise ValueError('independent directory changed while verifying')
            db.execute('UPDATE pending SET done=1 WHERE path=?',(row[0],));put(db,'counters',counters);db.commit()
        missing=db.execute('SELECT p.path FROM producer.observed p WHERE NOT EXISTS(SELECT 1 FROM seen s WHERE s.path=p.path AND s.kind=p.kind AND s.mode=p.mode AND s.bytes=p.bytes AND s.sha256 IS p.sha256) LIMIT 1').fetchone()
        if missing:raise ValueError('independent complete membership differs')
        for relative,saved in db.execute('SELECT path,token FROM seen'):
            if identity(root/relative)!=json.loads(saved):raise ValueError('independent source changed before completion')
        if identity(root)!=intent['root_token']:raise ValueError('independent root changed before completion')
        files,size=db.execute("SELECT count(*),coalesce(sum(bytes),0) FROM seen WHERE kind='file'").fetchone()
        actual={'files':files,'bytes':size,'entries':db.execute('SELECT count(*) FROM seen').fetchone()[0]}
        if actual!=counters or files!=header['inventory']['item_count']+2:
            raise ValueError('independent completion counters differ')
        put(db,'complete',True);db.commit()
    if digest(index)!=value['catalogue']['sha256']:raise ValueError('producer catalogue changed during independent verification')
    return {**counters,'checkpoint':str(path),'catalogue_sha256':value['catalogue']['sha256']}



def admit_partial(target,prefix,inventory,marker):
    """Check an owned partial target before native overwrite; never repairs it."""
    target=exact(target);inventory=exact(inventory);prefix=Path(prefix)
    _value,_plan,index=inventory_inputs(inventory)
    if prefix.is_absolute() or '..' in prefix.parts or str(prefix)=='.':
        raise ValueError('invalid native source prefix')
    intent={'target':str(target),'root':identity(target),'inventory_sha256':digest(inventory)}
    key=hashlib.sha256(json.dumps(intent,sort_keys=True).encode()).hexdigest()
    home=inventory.parent/'partial-census'/key
    if not home.exists():
        with closing(sqlite3.connect(':memory:')) as initial:
            initial.execute('CREATE TABLE pending(path TEXT PRIMARY KEY,done INTEGER DEFAULT 0)')
            initial.execute("INSERT INTO pending(path) VALUES('')");initial.commit();raw=initial.serialize()
        init.owned_directory(home,intent,files={'queue.sqlite':raw})
    else:init.owned_directory(home,intent)
    with closing(sqlite3.connect((home/'queue.sqlite').as_uri()+'?mode=rw',uri=True)) as db:
        db.execute('PRAGMA cache_size=-2048');db.execute('PRAGMA temp_store=FILE')
        db.execute('PRAGMA mmap_size=0');db.execute('PRAGMA max_page_count=16384')
        db.execute('ATTACH DATABASE ? AS producer',(index.as_uri()+'?mode=ro&immutable=1',))
        # Repeat a cheap census when reusing the same partial target. File
        # byte verification belongs to Restic and the independent readback.
        db.execute('DELETE FROM pending');db.execute("INSERT INTO pending(path) VALUES('')");db.commit()
        seen=0
        while row:=db.execute('SELECT path FROM pending WHERE done=0 LIMIT 1').fetchone():
            directory=exact(target/row[0])
            with os.scandir(directory) as members:
                for item in members:
                    path=exact(item.path);relative=path.relative_to(target)
                    if relative.as_posix()==marker:continue  # Caller verified its native owner.
                    info=path.lstat()
                    kind='file' if stat.S_ISREG(info.st_mode) else 'directory' if stat.S_ISDIR(info.st_mode) else 'unsupported'
                    if relative==prefix or prefix.is_relative_to(relative):
                        if kind!='directory':raise ValueError('native restore ancestor is a foreign file')
                    elif relative.is_relative_to(prefix):
                        key=relative.relative_to(prefix).as_posix()
                        declared=db.execute('SELECT kind FROM producer.observed WHERE path=?',(key,)).fetchone()
                        if declared!=(kind,):raise ValueError('foreign/redirected partial restore member')
                    else:raise ValueError('foreign partial restore namespace')
                    if kind=='unsupported' or (kind=='file' and info.st_nlink!=1):
                        raise ValueError('unsupported partial restore member')
                    if kind=='directory':db.execute('INSERT INTO pending(path) VALUES(?)',(relative.as_posix(),))
                    seen+=1
                    if seen>2_001_024:raise ValueError('partial restore population exceeds bound')
            db.execute('UPDATE pending SET done=1 WHERE path=?',(row[0],));db.commit()
    if digest(index)!=_value['catalogue']['sha256']:
        raise ValueError('catalogue changed during partial admission')


def database(restored, destination):
    """Bounded decode retains the exact logical image as useful validation evidence.

    Compressed historical bytes remain in custody. Sidecars are preserved as
    literal inventory members; this Backup/4 descriptor defines a sealed DB.
    """
    header=document(restored/'snapshot.json')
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
        check=connection.execute('PRAGMA integrity_check')
        if check.fetchone()!=('ok',) or check.fetchone() is not None:
            raise ValueError('independent SQLite integrity failed')
        schema=connection.execute('SELECT 1 FROM sqlite_master LIMIT 1').fetchone()
        if schema is None:
            raise ValueError('empty SQLite schema')
    finally:
        connection.close()
    return {'decoded_bytes':db['byte_count'],'decoded_sha256':db['sha256'],'integrity':'ok'}


def receipt(work,p):
    report=document(work/'validation.json')
    archive=document(work/'archive.json')
    env=report.get('generated_object',{})
    plan=document(work/'plan.json')
    if (report.get('plan_sha256')!=digest(work/'plan.json')
        or report.get('inventory_sha256')!=digest(work/'inventory.json')
        or report.get('archive_sha256')!=digest(work/'archive.json')
        or report.get('source')!=p['source'] or report.get('repository')!=p['repository']
        or report.get('snapshot')!=archive.get('snapshot')
        or env.get('role')!='attestation' or env.get('result')!='pass'
        or env.get('binding')!={'artifact_id':plan['generated_object']['artifact_id'],'sha256':digest(work/'plan.json')}
        or report.get('original_retirement_authorized') is not False):
        raise ValueError('false or mismatched independent replacement receipt')
    inventory_inputs(work/'inventory.json')
    return report


def validate(work,source,restored):
    if __package__:
        from . import history
    else:
        import history
    plan=document(work/'plan.json');archive=document(work/'archive.json');inv=work/'inventory.json'
    if archive['plan_sha256']!=digest(work/'plan.json') or archive['inventory_sha256']!=digest(inv):
        raise ValueError('independent archive binding differs')
    restored_result=compare(restored,inv,purpose='validate-restored',on_checkpoint=lambda update:history.publish(work,independent_progress=update))
    source_result=compare(source,inv,purpose='validate-source',on_checkpoint=lambda update:history.publish(work,independent_progress=update))
    history.no_consumers(source,plan=plan)
    header=original_header(restored,plan)
    # Each decoded database is one bounded active file unit. Completed exact
    # images are reused; incomplete/foreign attempts remain diagnostic evidence.
    complete=None
    for candidate in work.glob('decoded-*.sqlite3'):
        if candidate.stat().st_size==header['database']['byte_count'] and digest(candidate)==header['database']['sha256']:
            complete=candidate;break
    decoded=complete or work/('decoded-'+time.strftime('%Y%m%dT%H%M%S')+'-'+str(os.getpid())+'.sqlite3')
    db=database(restored,decoded)
    report={'source':str(source),'repository':plan['repository'],'snapshot':archive['snapshot'],
            'plan_sha256':digest(work/'plan.json'),'inventory_sha256':digest(inv),'archive_sha256':digest(work/'archive.json'),
            'restored':str(restored),'restored_comparison':restored_result,'original_comparison':source_result,
            'sqlite':db,'decoded_evidence':str(decoded),'original_retirement_authorized':False,
            'restoration_command':[plan['python']['ref'],'-I','-B',str(history.HERE/'history.py'),'rehydrate','--work',str(work),'--plan-sha256',digest(work/'plan.json'),'--target','NEW_RAW_TARGET'],
            'retirement_condition':'parent validates installed original-address recovery and all consumer/protection exclusions; exact-path retirement only'}
    report['generated_object']=history.envelope('lattice-historical-custody-validation',str(source),
        [history.binding(inv),history.binding(work/'archive.json'),history.binding(Path(__file__))],
        binding={'artifact_id':plan['generated_object']['artifact_id'],'sha256':digest(work/'plan.json')})
    history.ev.atomic_json(work/'validation.json',report)
    history.ev.atomic_json(work/'address.json',{'original_address':str(source),'operation':str(work),
        'validation_sha256':digest(work/'validation.json'),'restore_command':report['restoration_command'],
        'generated_object':history.envelope('lattice-historical-address',str(source),[history.binding(work/'validation.json')])})
    return report
