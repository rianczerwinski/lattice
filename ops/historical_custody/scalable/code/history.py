"""One finalized Backup/4 generation into local Restic custody; never retires it.

Native custody owns archive transport and volume reservations. Stages admit
independently so an interrupted operator resumes a completed snapshot rather
than restarting the archive. The original address is an immutable alias.
"""
from __future__ import annotations

import argparse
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
import catalogue
import native_io
import initialization as init
import history_status

GiB = 1024**3


def checked(path):
    path = Path(path).absolute()
    if path.resolve() != path:
        raise ValueError(f'redirected path: {path}')
    return path


def envelope(kind, subject, sources, *, binding=None, schema_version=1):
    value = {'contract_version': 1, 'role': 'attestation' if binding else 'canonical',
             'kind': kind, 'schema': {'name': kind, 'version': schema_version},
             'artifact_id': 'artifact:' + str(uuid.uuid4()),
             'generated_at': time.strftime('%Y%m%dT%H%M%S'),
             'producer': {'name': 'lattice-history-custody', 'version': '2.0.0'},
             'subject': subject, 'sources': sources}
    if binding:
        value.update(binding=binding, validator={'name': 'history-independent', 'version': '2.0.0'}, result='pass')
    return value


def binding(path):
    return {'ref': str(path), 'revision': None, 'sha256': catalogue.digest(path, unaliased=False)}


def code_bindings():
    paths = [p for p in HERE.rglob('*.py') if '__pycache__' not in p.parts]
    return [binding(p) for p in sorted([*paths, HERE.parent/'register.py'])]




def no_consumers(source, *, plan):
    """Use the plan-bound native census; no unavailable/partial empty success."""
    work=checked(plan['operation'])
    ident=time.strftime('%Y%m%dT%H%M%S')+'-'+uuid.uuid4().hex[:8]
    args=['-nP','+D',str(source)]
    ev.atomic_json(work/('census-'+ident+'-request.json'),
                   {'args':args,'tool':plan['open_file_tool'],'plan_sha256':ev.sha256(work/'plan.json')})
    result,output=native_io.run(plan['open_file_tool']['ref'],args,work/('census-'+ident+'.raw'),
                                descriptors=native.child_lock_fds(),timeout=120)
    ev.atomic_json(work/('census-'+ident+'-result.json'),result)
    if result['exit']!=1 or result['refusal'] or output.strip():
        raise ValueError('active consumer or unavailable native census; retained evidence '+ident)



def publish(work, **update):
    p = work / 'status.json'
    state = json.loads(p.read_text()) if p.exists() else {'started': time.time(), 'completed': []}
    if 'native_progress' in update and update['native_progress'] is None and state.get('native_progress') is not None:
        state['last_native_progress'] = state['native_progress']
    state.update(update, memory_reported_units='KiB' if sys.platform=='linux' else 'bytes', updated_at=time.strftime('%Y%m%dT%H%M%S'), elapsed_seconds=time.time()-state['started'],
                 cpu_seconds=sum(resource.getrusage(resource.RUSAGE_SELF)[:2]), memory_reported=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                 free_bytes=shutil.disk_usage(work).free)
    state = history_status.derive(work, state)
    ev.atomic_json(p, state)


def catalogue_ceiling(inventory_bytes, file_count):
    # Existing inventory bytes include names and digests. The multipliers allow
    # SQLite keys/rows and verifier state; the enforced byte ceiling refuses
    # an unusual directory layout rather than trusting the estimate as proof.
    return min(catalogue.MAX_DATABASE_BYTES,
               ((64*1024**2+8*inventory_bytes+2048*file_count+4095)//4096)*4096)


def prepare(source, work, repository, restic):
    source, work, repository, restic = map(checked, (source, work, repository, Path(restic).resolve()))
    if source.parent.name != 'backups':
        raise ValueError('only a direct legacy backups generation is eligible')
    if any(a == b or a.is_relative_to(b) or b.is_relative_to(a) for a,b in ((source,work),(source,repository),(work,repository))):
        raise ValueError('source, operation and repository must be disjoint')
    header, summary = catalogue.inspect_generation(source)
    tool=shutil.which('lsof')
    if tool is None:raise ValueError('native lsof is required for source consumer exclusion')
    tool=Path(tool).resolve()
    config = checked(repository / 'config')
    if not config.is_file():
        raise ValueError('initialize explicit local repository before preparing')
    total, n = summary['source_bytes'], summary['file_count']
    ceiling=catalogue_ceiling(header['inventory']['byte_count'],n)
    # No full-copy staging. Charge all data twice without assuming compression
    # or deduplication, a retained decoded DB, small-file allocation overhead,
    # native pack/cache headroom, and inventory/SQLite metadata.
    budget = 2 * total + header['database']['byte_count'] + 2 * n * 4096 + 2 * GiB + 6*ceiling
    plan = {'contract_version': 'LatticeHistoricalCustody/2.0', 'source': str(source),
            'source_root': [source.stat().st_dev, source.stat().st_ino], 'operation':str(work),
            'open_file_tool':binding(tool),'catalogue_bytes':ceiling,'inventory_bytes':header['inventory']['byte_count'], 'repository': str(repository),
            'repository_config': binding(config), 'restic': binding(restic), 'code': code_bindings(),
            'python': binding(Path(sys.executable).resolve()), 'python_version':sys.version,
            'manifest': binding(source/'snapshot.json'), 'inventory': binding(source/'inventory.jsonl'),
            'source_bytes': total, 'file_count': n, 'decoded_bytes': header['database']['byte_count'],
            'peak_incremental_bytes': budget, 'reserve_bytes': 10*GiB,
            'budget_basis': '2*S+B+2*N*4096+2GiB+6*C; C bounds producer and five initial comparison databases; no compression/dedup savings assumed; existing free-space admission remains a sampled peak, not a hard physical cap',
            'original_retirement': 'parent only; no automatic retirement permission',
            'verification_payloads': {
                'classification': 'disposable-at-creation; failed/partial/surprising payloads remain evidence',
                'raw': {'path': str(work/'restore'), 'regenerate': 'recover exact plan/archive snapshot into new owned raw target; independent inventory comparison'},
                'decoded': {'path_pattern': str(work/'decoded-*.sqlite3'), 'regenerate': 'independent verify_history.database from exact archived lattice.sqlite3.gz; original descriptor hash/length/integrity'},
                'cli': {'path_rule': 'explicit new --to destination and sibling .NAME.historical-raw; classification recorded before creation', 'regenerate': 'supported lattice restore ORIGINAL_ADDRESS --to NEW_DESTINATION via retained alias'},
                'release_condition': 'parent confirms installed original-address restoration and consumer exclusions, retains receipts/hashes/keys/config/code and successful comparison; no failed or unique payload may retire',
                'retirement': 'parent exact paths only; never automatic; no forget/prune'}}
    intent = dict(plan)
    plan['generated_object'] = envelope('lattice-historical-custody', str(source), [plan['manifest'],plan['inventory'],plan['repository_config'],plan['restic'],plan['python'],plan['open_file_tool'],*plan['code']], schema_version=2)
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
    from verify_history import document
    p = document(work/'plan.json')
    if p['contract_version'] != 'LatticeHistoricalCustody/2.0' or p['reserve_bytes'] != 10*GiB:
        raise ValueError('unsupported plan')
    if (p.get('operation')!=str(work) or any(type(p.get(key)) is not int or p[key]<=0
        for key in ('source_bytes','decoded_bytes','file_count','inventory_bytes','catalogue_bytes','peak_incremental_bytes'))
        or not 3<=p['file_count']<=catalogue.MAX_FILES+2
        or not 1<=p['inventory_bytes']<=catalogue.MAX_INVENTORY_BYTES
        or p['catalogue_bytes']!=catalogue_ceiling(p['inventory_bytes'],p['file_count'])
        or p['peak_incremental_bytes'] != 2*p['source_bytes']+p['decoded_bytes']+2*p['file_count']*4096+2*GiB+6*p['catalogue_bytes']):
        raise ValueError('capacity plan differs')
    for b in [p['restic'],p['repository_config'],p['python'],p['open_file_tool'],*p['code']]:
        if catalogue.digest(checked(b['ref']),unaliased=False) != b['sha256']:
            raise ValueError('bound code/config drift: ' + b['ref'])
    if p['code'] != code_bindings():
        raise ValueError('producer code membership drift')
    if p['python']['ref']!=str(Path(sys.executable).resolve()) or p['python_version']!=sys.version:
        raise ValueError('Python execution route differs')
    if require_source:
        s = checked(p['source'])
        if [s.stat().st_dev,s.stat().st_ino] != p['source_root']:
            raise ValueError('source generation replaced')
        for name,ceiling in (('manifest',catalogue.HEADER_BYTES),('inventory',p['inventory_bytes'])):
            b=p[name];path=checked(b['ref'])
            if path.stat().st_size>ceiling or (name=='inventory' and path.stat().st_size!=ceiling):
                raise ValueError('bound source descriptor size drift')
            if catalogue.digest(path) != b['sha256']:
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
    args=['-r',p['repository'],'--no-cache',*args]
    ident=time.strftime('%Y%m%dT%H%M%S')+'-'+uuid.uuid4().hex[:8]
    request={'args':args,'restic':p['restic'],'started_at':ident,'plan_sha256':ev.sha256(work/'plan.json')}
    ev.atomic_json(work/('native-'+ident+'-request.json'),request)
    if stream:publish(work,native_progress=None,native_state='running')
    result,output=native_io.run(p['restic']['ref'],args,work/('native-'+ident+'.jsonl'),
        descriptors=native.child_lock_fds(),stream=stream,timeout=12*3600 if stream else 6*3600,
        on_progress=(lambda event:publish(work,native_progress=native.progress_summary(event))) if stream else None)
    result['output_sha256']=ev.sha256(Path(result['output']))
    result['plan_sha256']=request['plan_sha256']
    if stream:result['native_final']=history_status.final_native(result,output)
    ev.atomic_json(work/('native-'+ident+'-result.json'),result)
    if stream:
        publish(work,native_progress=None,native_state='failed' if result['exit'] or result['refusal'] else 'idle',
            native_final=result['native_final'],native_result=str(work/('native-'+ident+'-result.json')))
    if result['exit'] or result['refusal']:
        raise ValueError('native operation failed/refused; retained evidence '+ident)
    return output



def inventory(work, p):
    import verify_history as oracle
    source=Path(p['source']);no_consumers(source,plan=p)
    last=0.0
    def progress(update):
        nonlocal last
        if time.monotonic()-last>=2:
            publish(work,phase='inventory',inventory_progress=update);last=time.monotonic()
    with catalogue.Catalogue(work/'catalogue',source,ev.sha256(work/'plan.json'),max_database_bytes=p['catalogue_bytes']) as index:
        counts=index.scan(on_checkpoint=progress,on_activity=progress)
        path=index.path
    descriptor={'ref':str(path),'sha256':ev.sha256(path),'byte_count':path.stat().st_size}
    doc={'contract_version':'LatticeHistoricalInventory/2.0','source':p['source'],
         'plan_sha256':ev.sha256(work/'plan.json'),'catalogue':descriptor,'counts':counts}
    output=work/'inventory.json'
    if output.exists():
        old,_,_=oracle.inventory_inputs(output)
        if any(old.get(key)!=value for key,value in doc.items()):
            raise ValueError('existing historical catalogue publication differs')
    else:
        doc['generated_object']=envelope('lattice-historical-inventory',p['source'],
            [binding(work/'plan.json'),binding(path),p['manifest'],p['inventory']],schema_version=2)
        ev.atomic_json(output,doc)
    publish(work,phase='inventoried',completed=['prepared','inventory'],inventory_sha256=ev.sha256(output))



def archive(work,p):
    import verify_history as oracle
    oracle.compare(Path(p['source']),work/'inventory.json',purpose='archive-source',on_checkpoint=lambda update:publish(work,independent_progress=update))
    no_consumers(Path(p['source']),plan=p)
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


def native_results(work):
    records=[]
    for path in work.glob('native-*-result.json'):
        if len(records)>=1024:raise ValueError('native result census exceeds bound')
        records.append(path)
    return sorted(records)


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
    import verify_history as oracle
    oracle.admit_partial(target,Path(p['source']).relative_to('/'),work/'inventory.json',init.MARKER)
    expected=['-r',p['repository'],'--no-cache','restore',snapshot,'--target',str(target),'--overwrite','always','--verify','--json']
    key=hashlib.sha256(os.fsencode(target)).hexdigest()
    complete=work/('readback-'+key+'.json')
    identity['root']=[target.stat().st_dev,target.stat().st_ino]
    if complete.exists():
        saved=oracle.document(complete)
        if saved.get('identity')!=identity:
            raise ValueError('retained native readback identity differs')
        result_path=checked(saved['result']['ref'])
        if ev.sha256(result_path)!=saved['result']['sha256']:
            raise ValueError('retained native readback result differs')
        result=oracle.document(result_path)
        if (result['exit'] or result.get('refusal') or result['args']!=[p['restic']['ref'],*expected]
            or result.get('plan_sha256')!=ev.sha256(work/'plan.json')
            or ev.sha256(checked(result['output']))!=result['output_sha256']):
            raise ValueError('native readback completion cannot be reused')
    else:
        adopted=None
        # This bounded native request/result roster is the existing operation
        # log, not another execution registry. Missing acknowledgement can be
        # reconciled from an exact completed result without another restore.
        for path in native_results(work):
            result=oracle.document(path)
            if (result.get('args')==[p['restic']['ref'],*expected] and result.get('exit')==0
                and not result.get('refusal') and result.get('plan_sha256')==ev.sha256(work/'plan.json')
                and ev.sha256(checked(result['output']))==result.get('output_sha256')):
                adopted=path
        if adopted is None:
            call(work,p,expected[3:],stream=True)
            for path in native_results(work):
                result=oracle.document(path)
                if (result.get('args')==[p['restic']['ref'],*expected] and result.get('exit')==0
                    and not result.get('refusal') and result.get('plan_sha256')==ev.sha256(work/'plan.json')
                    and ev.sha256(checked(result['output']))==result.get('output_sha256')):
                    adopted=path
        if adopted is None:raise ValueError('native readback lacks an exact completed result')
        ev.atomic_json(complete,{'identity':identity,'result':binding(adopted),
            'generated_object':envelope('lattice-historical-native-readback',str(target),
                [binding(work/'plan.json'),binding(work/'archive.json'),binding(adopted)])})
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
    oracle.compare(restored,work/'inventory.json',purpose='recover')
    # Return the exact original relative tree; caller can use installed native
    # lattice restore on it. No old source or other destination is overwritten.
    return {'original_address':p['source'],'materialized_generation':str(restored),
            'native_restore_command':['lattice','restore',str(restored),'--to','NEW_NONEXISTENT_DESTINATION']}


def rehydrate(work,p,target):
    """Make the old address usable by unchanged readers after loose retirement.

    Atomic no-replace publication uses the generation's native initializer.
    A crash after rename is reconciled from bytes;
    no partially restored generation becomes visible to legacy discovery.
    """
    import verify_history as oracle
    oracle.receipt(work,p)
    source=checked(p['source'])
    if source.exists():
        # Reconcile an interrupted completed rename; an original still at this
        # path also remains intact. Exact whole-tree bytes are the authority.
        oracle.compare(source,work/'inventory.json',purpose='rehydrate-existing')
        return {'original_address':str(source),'disposition':'already-materialized-exactly'}
    restored=Path(recover(work,p,target)['materialized_generation'])
    if restored.stat().st_dev!=source.parent.stat().st_dev:
        raise ValueError('exclusive same-volume publication required')
    init.publish_exclusive(restored,source)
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
