"""One finalized Backup/4 generation into local Restic custody; never retires it.

Native custody owns archive transport and volume reservations. Stages admit
independently so an interrupted operator resumes a completed snapshot rather
than restarting the archive. The original address is an immutable alias.
"""
from __future__ import annotations

import argparse
import ctypes
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import shutil
import stat
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE / 'custody'))
import custody as native
import snapshot_evidence as ev
import staging_archive
import initialization as init
import history_status

GiB = 1024**3


def checked(path):
    path = Path(path).absolute()
    if path.resolve() != path:
        raise ValueError(f'redirected path: {path}')
    return path


def envelope(kind, subject, sources, *, binding=None):
    value = {'contract_version': 1, 'role': 'attestation' if binding else 'canonical',
             'kind': kind, 'schema': {'name': kind, 'version': 1},
             'artifact_id': 'artifact:' + str(uuid.uuid4()),
             'generated_at': time.strftime('%Y%m%dT%H%M%S'),
             'producer': {'name': 'lattice-history-custody', 'version': '1.0.0'},
             'subject': subject, 'sources': sources}
    if binding:
        value.update(binding=binding, validator={'name': 'history-independent', 'version': '1.0.0'}, result='pass')
    return value


def binding(path):
    return {'ref': str(path), 'revision': None, 'sha256': ev.sha256(path)}


def code_bindings():
    return [binding(p) for p in sorted(HERE.rglob('*.py')) if '__pycache__' not in p.parts]


def safe_relative(value):
    p = Path(value)
    if not isinstance(value, str) or not value or len(os.fsencode(value))>4096 or p.is_absolute() or p.as_posix() != value or '..' in p.parts or '\x00' in value:
        raise ValueError('unsafe inventory address')
    return p


def expected(source):
    """Only this finalized Backup/4 format; original encodings stay untouched."""
    source = checked(source)
    manifest = source / 'snapshot.json'
    if not re.fullmatch(r'\d{8}T\d{6}-[0-9a-f-]+', source.name) or not source.is_dir():
        raise ValueError('exact finalized date-named generation required')
    checked(manifest)
    header = json.loads(manifest.read_bytes())
    descriptor = header.get('inventory', {})
    if header.get('contract_version') != 'LatticeBackup/4.0' or descriptor.get('path') != 'inventory.jsonl' or descriptor.get('encoding') != 'canonical-jsonl-v1':
        raise ValueError('only exact finalized Backup/4 supported')
    inv = checked(source / 'inventory.jsonl')
    if ev.sha256(inv) != descriptor['sha256'] or inv.stat().st_size != descriptor['byte_count']:
        raise ValueError('inventory descriptor differs')
    entries = {}
    with inv.open() as stream:
        for line in stream:
            if len(line) > 65536 or len(entries) >= 100000:
                raise ValueError('one-generation bounded inventory exceeded')
            item = json.loads(line)
            key = str(safe_relative(item['path']))
            if key in entries or key in {'snapshot.json', 'inventory.jsonl'} or type(item['byte_count']) is not int or item['byte_count'] < 0:
                raise ValueError('duplicate/invalid inventory entry')
            if not re.fullmatch('[0-9a-f]{64}', item['sha256']) or type(item['mode']) is not int:
                raise ValueError('invalid file identity')
            entries[key] = {'kind': 'file', 'bytes': item['byte_count'], 'sha256': item['sha256'], 'mode': item['mode']}
    if len(entries) != descriptor['item_count']:
        raise ValueError('inventory count differs')
    for p in (manifest, inv):
        entries[p.name] = {'kind': 'file', 'bytes': p.stat().st_size, 'sha256': ev.sha256(p), 'mode': stat.S_IMODE(p.stat().st_mode)}
    db = header.get('database', {})
    if db.get('path') != 'lattice.sqlite3.gz' or db.get('encoding') != 'gzip' or db['path'] not in entries or type(db['byte_count']) is not int or db['byte_count'] < 512:
        raise ValueError('supported compressed SQLite identity required')
    return header, entries


def no_consumers(source):
    # This is a point-in-time check, not a hostile same-user writer fence.
    result = subprocess.run(['/usr/sbin/lsof', '-nP', '+D', str(source)], capture_output=True, text=True, timeout=120)
    if result.returncode != 1 or result.stdout.strip() or result.stderr.strip():
        raise ValueError('active consumer or unavailable open-file census: ' + result.stderr[-500:])


def publish(work, **update):
    p = work / 'status.json'
    state = json.loads(p.read_text()) if p.exists() else {'started': time.time(), 'completed': []}
    if 'native_progress' in update and update['native_progress'] is None and state.get('native_progress') is not None:
        state['last_native_progress'] = state['native_progress']
    state.update(update, updated_at=time.strftime('%Y%m%dT%H%M%S'), elapsed_seconds=time.time()-state['started'],
                 cpu_seconds=sum(resource.getrusage(resource.RUSAGE_SELF)[:2]), memory_reported=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                 free_bytes=shutil.disk_usage(work).free)
    state = history_status.derive(work, state)
    ev.atomic_json(p, state)


def prepare(source, work, repository, restic):
    source, work, repository, restic = map(checked, (source, work, repository, Path(restic).resolve()))
    if source.parent.name != 'backups':
        raise ValueError('only a direct legacy backups generation is eligible')
    if any(a == b or a.is_relative_to(b) or b.is_relative_to(a) for a,b in ((source,work),(source,repository),(work,repository))):
        raise ValueError('source, operation and repository must be disjoint')
    header, entries = expected(source)
    config = checked(repository / 'config')
    if not config.is_file():
        raise ValueError('initialize explicit local repository before preparing')
    total = sum(e['bytes'] for e in entries.values())
    n = len(entries)
    # No full-copy staging. Charge all data twice without assuming compression
    # or deduplication, a retained decoded DB, small-file allocation overhead,
    # native pack/cache headroom, and inventory/SQLite metadata.
    budget = 2 * total + header['database']['byte_count'] + 2 * n * 4096 + 2 * GiB
    plan = {'contract_version': 'LatticeHistoricalCustody/1.0', 'source': str(source),
            'source_root': [source.stat().st_dev, source.stat().st_ino], 'repository': str(repository),
            'repository_config': binding(config), 'restic': binding(restic), 'code': code_bindings(),
            'python': binding(Path(sys.executable).resolve()), 'python_version':sys.version,
            'manifest': binding(source/'snapshot.json'), 'inventory': binding(source/'inventory.jsonl'),
            'source_bytes': total, 'file_count': n, 'decoded_bytes': header['database']['byte_count'],
            'peak_incremental_bytes': budget, 'reserve_bytes': 10*GiB,
            'budget_basis': '2*S + B + 2*N*4096 + 2GiB; no staging copy, compression/dedup savings assumed zero; sampled native growth, not hard physical cap',
            'original_retirement': 'parent only; no automatic retirement permission',
            'verification_payloads': {
                'classification': 'disposable-at-creation; failed/partial/surprising payloads remain evidence',
                'raw': {'path': str(work/'restore'), 'regenerate': 'recover exact plan/archive snapshot into new owned raw target; independent inventory comparison'},
                'decoded': {'path_pattern': str(work/'decoded-*.sqlite3'), 'regenerate': 'independent verify_history.database from exact archived lattice.sqlite3.gz; original descriptor hash/length/integrity'},
                'cli': {'path_rule': 'explicit new --to destination and sibling .NAME.historical-raw; classification recorded before creation', 'regenerate': 'supported lattice restore ORIGINAL_ADDRESS --to NEW_DESTINATION via retained alias'},
                'release_condition': 'parent confirms installed original-address restoration and consumer exclusions, retains receipts/hashes/keys/config/code and successful comparison; no failed or unique payload may retire',
                'retirement': 'parent exact paths only; never automatic; no forget/prune'}}
    intent = dict(plan)
    plan['generated_object'] = envelope('lattice-historical-custody', str(source), [plan['manifest'],plan['inventory'],plan['repository_config'],plan['restic'],plan['python'],*plan['code']])
    init.owned_directory(work, intent, files={'plan.json': json.dumps(plan, sort_keys=True, indent=2).encode()+b'\n'})
    # Acknowledged plans and completed units retain their original identities.
    saved = load(work)
    if {k:v for k,v in saved.items() if k!='generated_object'} != intent:
        raise ValueError('prepared plan differs from initialization intent')
    if not (work/'status.json').exists():
        publish(work, phase='prepared', completed=['prepared'], remaining=['inventory','archive','validate','address-restoration-qualification','parent-retirement'])
    return saved


def load(work, *, require_source=True):
    work = checked(work)
    p = json.loads((work/'plan.json').read_text())
    if p['contract_version'] != 'LatticeHistoricalCustody/1.0' or p['reserve_bytes'] != 10*GiB:
        raise ValueError('unsupported plan')
    if p['peak_incremental_bytes'] != 2*p['source_bytes']+p['decoded_bytes']+2*p['file_count']*4096+2*GiB:
        raise ValueError('capacity plan differs')
    for b in [p['restic'],p['repository_config'],p['python'],*p['code']]:
        if ev.sha256(checked(b['ref'])) != b['sha256']:
            raise ValueError('bound code/config drift: ' + b['ref'])
    if p['code'] != code_bindings():
        raise ValueError('producer code membership drift')
    if p['python']['ref']!=str(Path(sys.executable).resolve()) or p['python_version']!=sys.version:
        raise ValueError('Python execution route differs')
    if require_source:
        s = checked(p['source'])
        if [s.stat().st_dev,s.stat().st_ino] != p['source_root']:
            raise ValueError('source generation replaced')
        for b in [p['manifest'],p['inventory']]:
            if ev.sha256(checked(b['ref'])) != b['sha256']:
                raise ValueError('bound source descriptor drift')
    return p


@contextmanager
def admitted(work, plan, *, reservation_state=None, reservation_fd=None):
    fd = os.open(work/'operation.lock', os.O_CREAT|os.O_RDWR, 0o600)
    previous = native._DISK_FDS
    try:
        fcntl.flock(fd, fcntl.LOCK_EX|fcntl.LOCK_NB)
        options={} if reservation_state is None else {'state':reservation_state}
        with reservation_scope(work, plan, reservation_fd=reservation_fd, **options) as lease:
            native._DISK_FDS = (*previous,fd,lease)
            yield
    finally:
        native._DISK_FDS = previous
        os.close(fd)


@contextmanager
def reservation_scope(work, plan, *, reservation_fd=None, **options):
    if reservation_fd is None:
        with native.capacity.reservation(work, plan['peak_incremental_bytes'], owner='lattice-history:'+Path(plan['source']).name, **options) as lease:
            yield lease
    else:
        # The CLI acquired this same-volume lease and passes it through native
        # children. Borrowing avoids charging the identical operation twice.
        info = os.fstat(reservation_fd)
        saved = json.loads(os.pread(reservation_fd, 65536, 0))
        if not stat.S_ISREG(info.st_mode) or saved['volume'] != work.stat().st_dev or saved['plannedBytes'] != plan['peak_incremental_bytes'] or saved['reserveBytes'] != plan['reserve_bytes'] or saved['owner'] != 'lattice-history-cli:'+ev.sha256(work/'plan.json'):
            raise ValueError('borrowed CLI reservation differs')
        yield reservation_fd


def call(work, p, args, *, stream=False):
    args = ['-r',p['repository'],'--no-cache',*args]
    ident = time.strftime('%Y%m%dT%H%M%S')+'-'+uuid.uuid4().hex[:8]
    request = {'args':args,'restic':p['restic'],'started_at':ident}
    ev.atomic_json(work/f'native-{ident}-request.json',request)
    if stream:
        publish(work, native_progress=None, native_state='running')
        result, output = native.run_restic_backup(p['restic']['ref'],args,on_progress=lambda u:publish(work,native_progress=u))
    else:
        result, output = native.run_restic(p['restic']['ref'],args)
    (work/f'native-{ident}.jsonl').write_text(output)
    ev.atomic_json(work/f'native-{ident}-result.json',result)
    if stream:
        publish(work, native_progress=None, native_state='failed' if result['exit'] else 'idle',
                native_final=history_status.final_native(result, output), native_result=str(work/f'native-{ident}-result.json'))
    if result['exit']:
        raise ValueError(f'native operation failed; evidence {ident}')
    return output


def inventory(work, p):
    source = Path(p['source'])
    no_consumers(source)
    _, declared = expected(source)
    def progress(u):
        publish(work,phase='inventory',inventory_progress=u)
    entries = staging_archive.checkpoint_inventory(source,work/'inventory.sqlite',on_progress=progress)
    if len(entries)>2*p['file_count']+1024:
        raise ValueError('historical directory metadata exceeds bounded peak model')
    files = {k:v for k,v in entries.items() if v['kind']=='file'}
    if set(files) != set(declared):
        raise ValueError('undeclared or missing historical payload')
    for k,e in entries.items():
        path = checked(source/safe_relative(k))
        mode = path.lstat().st_mode
        if e['kind'] not in {'file','directory'} or (e['kind']=='file' and path.stat().st_nlink != 1):
            raise ValueError('unsupported symlink/special object/file alias')
        if e['kind']=='file' and any(e[field] != declared[k][field] for field in ('bytes','sha256')):
            raise ValueError('source bytes disagree with original inventory: '+k)
        e['mode'] = stat.S_IMODE(mode)
        if e['kind']=='file' and e['mode'] != declared[k]['mode']:
            raise ValueError('source mode disagrees with original inventory')
    doc = {'source':p['source'],'entries':entries,'plan_sha256':ev.sha256(work/'plan.json')}
    ev.atomic_json(work/'inventory.json',doc)
    publish(work,phase='inventoried',completed=['prepared','inventory'],inventory_sha256=ev.sha256(work/'inventory.json'))


def archive(work,p):
    import verify_history as oracle
    oracle.compare(Path(p['source']),work/'inventory.json')
    no_consumers(Path(p['source']))
    tag = 'lattice-historical-unit:'+ev.sha256(work/'plan.json')
    rows = json.loads(call(work,p,['snapshots','--json','--tag',tag]))
    if not isinstance(rows,list) or len(rows)>1 or any(row.get('paths') != [p['source']] or tag not in row.get('tags',[]) for row in rows):
        raise ValueError('ambiguous or wrong native checkpoint')
    if not rows:
        call(work,p,['backup',p['source'],'--tag',tag,'--json'],stream=True)
        rows = json.loads(call(work,p,['snapshots','--json','--tag',tag]))
    if len(rows)!=1 or rows[0].get('paths') != [p['source']] or tag not in rows[0].get('tags',[]):
        raise ValueError('native snapshot identity differs')
    snapshot=rows[0]['id']
    if not re.fullmatch('[0-9a-f]{64}',snapshot):
        raise ValueError('full immutable native snapshot ID required')
    body={'source':p['source'],'repository':p['repository'],'snapshot':snapshot,
          'plan_sha256':ev.sha256(work/'plan.json'),'inventory_sha256':ev.sha256(work/'inventory.json')}
    ev.atomic_json(work/'archive.json',body)
    publish(work,phase='archived',completed=['prepared','inventory','archive'],snapshot=snapshot)


def restore_raw(work,p,target):
    receipt=json.loads((work/'archive.json').read_text())
    if receipt['source']!=p['source'] or receipt['repository']!=p['repository'] or receipt['plan_sha256']!=ev.sha256(work/'plan.json') or receipt['inventory_sha256']!=ev.sha256(work/'inventory.json'):
        raise ValueError('replacement receipt binding differs')
    snapshot=receipt['snapshot']
    row=json.loads(call(work,p,['snapshots',snapshot,'--json']))
    if len(row)!=1 or row[0]['id']!=snapshot or row[0]['paths']!=[p['source']] or 'lattice-historical-unit:'+receipt['plan_sha256'] not in row[0].get('tags',[]):
        raise ValueError('replacement native identity differs')
    target=checked(target)
    for protected in (Path(p['source']),Path(p['repository'])):
        if target==protected or target.is_relative_to(protected) or protected.is_relative_to(target):
            raise ValueError('restore destination intersects protected custody/source')
    owner=checked(target.with_name(target.name+'.owner.json'))
    identity={'plan_sha256':receipt['plan_sha256'],'snapshot':snapshot,'target':str(target)}
    if owner.exists():
        saved=json.loads(owner.read_text())
        if any(saved[k]!=v for k,v in identity.items()) or saved['root']!=[target.stat().st_dev,target.stat().st_ino]:
            raise ValueError('restore ownership differs')
    else:
        saved=init.owned_directory(target, identity)
        ev.atomic_json(owner, {**identity, 'root':saved['root']})
    # A resumed owned raw target may contain only the native source ancestors
    # and a subset of the bound entries. Reject redirects/foreign data BEFORE
    # native --overwrite can act. Incomplete native files may be repaired.
    entries=json.loads((work/'inventory.json').read_text())['entries']
    prefix=Path(p['source']).relative_to('/')
    allowed={str(parent) for parent in prefix.parents if str(parent)!='.'}|{str(prefix)}
    allowed.update(str(prefix/Path(k)) for k in entries)
    for directory,dirs,files in os.walk(target,followlinks=False):
        for name in [*dirs,*files]:
            member=Path(directory)/name
            rel=member.relative_to(target).as_posix()
            if rel == init.MARKER:
                init.owned_directory(target, identity)
                continue
            if rel not in allowed or member.is_symlink() or not (member.is_file() or member.is_dir()) or (member.is_file() and member.stat().st_nlink!=1):
                raise ValueError('foreign/redirected partial restore member')
    # Native --overwrite always reuses verified matching chunks after interruption.
    call(work,p,['restore',snapshot,'--target',str(target),'--overwrite','always','--verify','--json'],stream=True)
    return target/Path(p['source']).relative_to('/')


def validate(work,p,target=None):
    import verify_history as oracle
    restored=restore_raw(work,p,target or work/'restore')
    report=oracle.validate(work,Path(p['source']),restored)
    publish(work,phase='validated-original-preserved',completed=['prepared','inventory','archive','validate'],
            attestation_sha256=ev.sha256(work/'validation.json'),remaining=['parent address-restoration qualification','parent exact loose retirement'],
            original_retirement_authorized=False)
    return report


def recover(work,p,target):
    import verify_history as oracle
    oracle.receipt(work,p)
    restored=restore_raw(work,p,target)
    oracle.compare(restored,work/'inventory.json')
    # Return the exact original relative tree; caller can use installed native
    # lattice restore on it. No old source or other destination is overwritten.
    return {'original_address':p['source'],'materialized_generation':str(restored),
            'native_restore_command':['lattice','restore',str(restored),'--to','NEW_NONEXISTENT_DESTINATION']}


def rehydrate(work,p,target):
    """Make the old address usable by unchanged readers after loose retirement.

    Atomic no-replace publication is the existing repository_checkpoint.py
    Darwin RENAME_EXCL pattern. A crash after rename is reconciled from bytes;
    no partially restored generation becomes visible to legacy discovery.
    """
    import verify_history as oracle
    oracle.receipt(work,p)
    source=checked(p['source'])
    if source.exists():
        # Reconcile an interrupted completed rename; an original still at this
        # path also remains intact. Exact whole-tree bytes are the authority.
        oracle.compare(source,work/'inventory.json')
        return {'original_address':str(source),'disposition':'already-materialized-exactly'}
    restored=Path(recover(work,p,target)['materialized_generation'])
    if sys.platform!='darwin' or restored.stat().st_dev!=source.parent.stat().st_dev:
        raise ValueError('exclusive same-volume Darwin publication required')
    rename=ctypes.CDLL(None,use_errno=True).renamex_np
    rename.argtypes=(ctypes.c_char_p,ctypes.c_char_p,ctypes.c_uint)
    rename.restype=ctypes.c_int
    if rename(os.fsencode(restored),os.fsencode(source),4)!=0:
        error=ctypes.get_errno();raise OSError(error,os.strerror(error),str(source))
    parent=os.open(source.parent,os.O_RDONLY)
    try:os.fsync(parent)
    finally:os.close(parent)
    result={'original_address':str(source),'disposition':'rehydrated-byte-exactly','plan_sha256':ev.sha256(work/'plan.json')}
    ev.atomic_json(work/'rehydration.json',result)
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=['prepare','inventory','archive','validate','recover','rehydrate','status'])
    parser.add_argument('--work',type=Path,required=True)
    parser.add_argument('--source',type=Path)
    parser.add_argument('--repository',type=Path)
    parser.add_argument('--restic',type=Path)
    parser.add_argument('--target',type=Path)
    parser.add_argument('--plan-sha256')
    parser.add_argument('--reservation-fd',type=int)
    args=parser.parse_args()
    if args.action=='prepare':
        if not all((args.source,args.repository,args.restic)):
            parser.error('prepare requires exact source, local repository and restic')
        print(json.dumps(prepare(args.source,args.work,args.repository,args.restic)));return
    work=checked(args.work)
    if args.action=='status':
        print(json.dumps(history_status.derive(work,json.loads((work/'status.json').read_text()))));return
    if args.plan_sha256!=ev.sha256(work/'plan.json'):
        parser.error('exact --plan-sha256 required; prepared request changed or omitted')
    p=load(work,require_source=args.action not in {'recover','rehydrate'})
    try:
        with admitted(work,p,reservation_fd=args.reservation_fd):
            publish(work,phase=args.action)
            if args.action in {'recover','rehydrate'}:
                if not args.target:parser.error('recover requires an exact new target')
                print(json.dumps((recover if args.action=='recover' else rehydrate)(work,p,args.target)))
            elif args.action=='validate':
                print(json.dumps(validate(work,p,args.target)))
            else:
                result={'inventory':inventory,'archive':archive,'validate':validate}[args.action](work,p)
                if result:print(json.dumps(result))
    except Exception as error:
        publish(work,phase='failed',failed_stage=args.action,error=f'{type(error).__name__}: {error}')
        raise


if __name__=='__main__':
    main()
