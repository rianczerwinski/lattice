"""Bounded synthetic Linux qualification, resumable from native helper checkpoints.

Run explicitly with --home PRIVATE_NEW_HOME --files 100001 --large-mib 64.
No live state, existing credentials, service activation or production retirement.
"""
from __future__ import annotations
import argparse
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import sqlite3
import sys
import time

ROOT=Path(__file__).resolve().parents[1]
CODE=ROOT/'ops/historical_custody/scalable/code'
sys.path.insert(0,str(CODE))
import history as h
import verify_history as oracle


def document(path):return oracle.document(path)


def acknowledged_cli(home,label,arguments):
    """Reuse only exact retained native completion; no child dispatch here."""
    for count,path in enumerate(home.glob('*-request.json')):
        if count>=1024:raise ValueError('bounded qualification request roster exceeded')
        request=document(path)
        if (request.get('unit')!=label or request.get('args')!=arguments
            or request.get('fixture_request_sha256')!=oracle.digest(home/'request.json')):continue
        result_path=path.with_name(path.name.replace('-request.json','-result.json'))
        if not result_path.exists():continue
        saved=document(result_path);raw=h.checked(saved['output'])
        if (saved['args']==arguments and saved['exit']==0 and not saved['refusal']
            and saved.get('output_complete') and raw.parent==home
            and raw.stat().st_size<=1024**2 and oracle.digest(raw)==saved.get('output_sha256')):
            return raw.read_text()
    return None


def first_plan(work,source,repo,binary,completed,held):
    """Continue a registered held original without preparing it again."""
    if source.exists():return h.prepare(source,work,repo,binary)
    plan=h.load(work,require_source=False)
    if 'registered' not in completed or [held.stat().st_dev,held.stat().st_ino]!=plan['source_root']:
        raise ValueError('missing original source is not this registered synthetic held generation')
    oracle.original_header(held,plan);oracle.receipt(work,plan)
    return plan


def journey(home,files,large_mib):
    from lattice.config import LatticeConfig
    from lattice.contracts import ProjectCreate
    from lattice.store import LatticeStore,SCHEMA_VERSION
    from lattice.snapshot import create_snapshot
    import lattice.snapshot as snapshot_source
    home=h.checked(home);binary=Path(shutil.which('restic')).resolve()
    native_root=Path(snapshot_source.__file__).resolve().parent
    native_code=[h.binding(path) for path in sorted(native_root.rglob('*.py')) if '__pycache__' not in path.parts]
    intent={'kind':'C-scalable-historical-synthetic-qualification/1.0','files':files,'large_mib':large_mib,
            'helper':h.code_bindings(),'runner':h.binding(Path(__file__).resolve()),
            'python':h.binding(Path(sys.executable).resolve()),'native_code':native_code,'restic':h.binding(binary),
            'classification':'synthetic fixtures disposable at creation; failed/partial/surprising evidence retained',
            'release':'parent exact paths after all independent downstream checks; retain compact bindings/results',
            'exclusions':'no production data, credential copy, actual upload/retirement, new provider/spend or live activation'}
    h.init.owned_directory(home,intent,files={'request.json':json.dumps(intent,sort_keys=True).encode()+b'\n'})
    state_path=home/'status.json'
    state=document(state_path) if state_path.exists() else {'started':time.time(),'completed':[]}
    units=['application','populate','repository','snapshot-0','snapshot-1','interrupted-inventory','inventory','archive-0','validate','archive-1','dedup','registered','alias-restore']
    def update(**values):
        if values.get('active') and values['active']!='populate':state['eta_seconds']=None
        state.update(values,updated_at=time.strftime('%Y%m%dT%H%M%S'),elapsed_seconds=time.time()-state['started'],
                     cpu_seconds=sum(resource.getrusage(resource.RUSAGE_SELF)[:2]),
                     peak_parent_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                     free_bytes=shutil.disk_usage(home).free)
        state['remaining']=[unit for unit in units if unit not in state['completed']]
        h.ev.atomic_json(state_path,state)
    def done(name,**values):
        if name not in state['completed']:state['completed'].append(name)
        update(active=None,latest_checkpoint=name,**values)
    sequence=0
    def command(label,arguments,expected=0,*,reuse=False):
        nonlocal sequence
        update(active=label)
        if reuse:
            retained=acknowledged_cli(home,label,arguments)
            if retained is not None:return retained
            destination=Path(arguments[arguments.index('--to')+1])
            if destination.exists():
                raise ValueError('existing application output lacks exact acknowledged CLI completion; preserve and inspect')
        sequence+=1
        name=time.strftime('%Y%m%dT%H%M%S')+'-'+str(os.getpid())+'-'+str(sequence)
        h.ev.atomic_json(home/(name+'-request.json'),{'unit':label,'args':arguments,'fixture_request_sha256':oracle.digest(home/'request.json')})
        result,output=h.native_io.run(arguments[0],arguments[1:],home/(name+'.raw'),
            descriptors=h.native.child_lock_fds(),timeout=3600,metadata_bytes=1024**2)
        result['output_sha256']=oracle.digest(Path(result['output']))
        h.ev.atomic_json(home/(name+'-result.json'),result)
        if result['exit']!=expected or result['refusal']:
            raise AssertionError(label+': '+str(result)+' '+output[-2000:])
        return output
    def helper(action,work,plan,**values):
        update(operation=str(work))
        args=[str(Path(sys.executable)), '-I','-B',str(CODE/'history.py'),action,'--work',str(work),'--plan-sha256',oracle.digest(work/'plan.json')]
        for key,value in values.items():args.extend(['--'+key,str(value)])
        return command(action,args)
    # Fixture copies and the helper's separately admitted peak are both charged;
    # the existing native kernel gate also protects outstanding other operators.
    fixture_budget=8*files*4096+8*large_mib*1024**2+2*h.GiB
    update(active='fixture-admission',remaining=['populate','native-snapshots','interrupt-resume','archive-validate','dedup','alias-restore'])
    with h.native.capacity.reservation(home,fixture_budget,owner='C-scalable-synthetic:'+oracle.digest(home/'request.json')) as lease:
        h.native._DISK_FDS=(*h.native._DISK_FDS,lease)
        live=home/'live';config=LatticeConfig(data_root=live,axisvi_root=None)
        if 'application' not in state['completed']:
            store=LatticeStore(config)
            existing=store.list_projects()
            if not existing:store.create_project(ProjectCreate(title='C retained synthetic truth',purpose='independent historical recovery oracle'))
            done('application')
        if 'populate' not in state['completed']:
            ready=state.get('populated_files',0)
            started=time.monotonic();initial=ready
            for number in range(ready,files):
                path=live/'acceptance/scalable-fixture'/str(number//512)/('file-'+str(number))
                path.parent.mkdir(parents=True,exist_ok=True)
                raw=hashlib.sha256(('C-known-file:'+str(number)).encode()).digest()
                if path.exists():
                    if path.read_bytes()!=raw:raise AssertionError('changed interrupted fixture')
                else:
                    with path.open('xb') as stream:stream.write(raw)
                    path.chmod(0o600 if number%2 else 0o640)
                if (number+1)%512==0:
                    elapsed=time.monotonic()-started;rate=(number+1-initial)/elapsed
                    update(active='populate',populated_files=number+1,files_per_second=rate,eta_seconds=(files-number-1)/rate)
            large=live/'acceptance/scalable-fixture/large.bin'
            expected=large_mib*1024**2
            if large.exists() and large.stat().st_size>expected:raise AssertionError('oversized fixture')
            offset=large.stat().st_size if large.exists() else 0
            if offset%(1024**2):raise AssertionError('partial deterministic fixture block; retain for inspection')
            with large.open('ab') as stream:
                for number in range(offset//1024**2,large_mib):
                    stream.write(hashlib.shake_256(('C-dedup-block:'+str(number)).encode()).digest(1024**2))
                stream.flush();os.fsync(stream.fileno())
            done('populate',populated_files=files,eta_seconds=0)
        password=home/'synthetic.password'
        h.init.private_file(password,b'C synthetic isolated repository only\n')
        os.environ['RESTIC_PASSWORD_FILE']=str(password)
        repo=home/'repository'
        if not (repo/'config').exists():command('repository-init',[str(binary),'-r',str(repo),'init','--json'])
        done('repository')
        sources=[]
        for number in range(2):
            label='snapshot-'+str(number);reason='C-scalable-'+str(number)
            address=Path(state[label]) if label in state else None
            if address is None:
                candidates=[]
                for path in config.backups.glob('*/snapshot.json'):
                    if document(path).get('reason')==reason:candidates.append(path.parent)
                if len(candidates)>1:raise AssertionError('ambiguous synthetic snapshot')
                update(active=label,native_capture_progress=str(config.backups))
                address=candidates[0] if candidates else create_snapshot(live,reason=reason,source_revision=oracle.digest(home/'request.json'),schema_version=SCHEMA_VERSION,state_digest=None)
                update(**{label:str(address)})
            sources.append(address);done(label)
        work=home/'operation-0'
        p=first_plan(work,sources[0],repo,binary,state['completed'],home/'held-original-generation')
        update(active='interrupt-resume',operation=str(work),peak_operation_bytes=p['peak_incremental_bytes'],fixture_reservation_bytes=fixture_budget,reserve_bytes=p['reserve_bytes'])
        if 'interrupted-inventory' not in state['completed']:
            script="""import os,sys
from pathlib import Path
sys.path.insert(0,sys.argv[1]);import history as h
work=Path(sys.argv[2]);p=h.load(work);original=h.catalogue.Catalogue.scan
def scan(self,**options):
    callback=options.get('on_checkpoint')
    def stop(value):
        if callback:callback(value)
        if value.get('phase')=='inventory' and value.get('committed_files',0)>=h.catalogue.CHECKPOINT_FILES:os._exit(37)
    options['on_checkpoint']=stop
    h.catalogue.CHECKPOINT_FILES=min(128,max(3,p['file_count']//4))
    return original(self,**options)
h.catalogue.Catalogue.scan=scan
with h.admitted(work,p):h.inventory(work,p)
"""
            command('interrupt-inventory',[str(Path(sys.executable)),'-I','-B','-c',script,str(CODE),str(work)],expected=37)
            with sqlite3.connect(work/'catalogue/index.sqlite') as db:
                count=db.execute("SELECT count(*) FROM observed WHERE kind='file'").fetchone()[0]
            if not 3<=count<p['file_count']:raise AssertionError('interruption lacked retained progress')
            done('interrupted-inventory',interrupted_committed_files=count)
        if 'inventory' not in state['completed']:
            helper('inventory',work,p);done('inventory')
        if 'archive-0' not in state['completed']:
            helper('archive',work,p);done('archive-0')
        if 'validate' not in state['completed']:
            helper('validate',work,p);done('validate')
        report=oracle.receipt(work,p)
        with sqlite3.connect(Path(report['decoded_evidence']).as_uri()+'?mode=ro&immutable=1',uri=True) as db:
            assert db.execute('SELECT title,purpose FROM projects').fetchall()==[('C retained synthetic truth','independent historical recovery oracle')]
        work2=home/'operation-1';p2=h.prepare(sources[1],work2,repo,binary)
        if 'archive-1' not in state['completed']:
            helper('inventory',work2,p2);helper('archive',work2,p2);done('archive-1')
        archives=[document(path/'archive.json') for path in (work,work2)]
        def summary(operation):
            rows=[]
            for path in h.native_results(operation):
                value=document(path)
                if 'backup' in value['args']:rows.append(value['native_final']['summary'])
            assert len(rows)==1,rows
            return rows[0]
        first,second=summary(work),summary(work2)
        if large_mib and second['data_added']>=first['data_added']/2:
            raise AssertionError('second generation did not demonstrate cross-generation deduplication')
        done('dedup',first_added_bytes=first['data_added'],second_added_bytes=second['data_added'])
        credential=work/'recovery.password';h.init.private_file(credential,password.read_bytes())
        registration=ROOT/'ops/historical_custody/scalable/register.py'
        if 'registered' not in state['completed']:
            command('register',[str(Path(sys.executable)),'-I','-B',str(registration),'--work',str(work),'--plan-sha256',oracle.digest(work/'plan.json'),'--password-file',str(credential)])
            done('registered')
        from lattice import historical_custody as resolver
        alias=resolver.read_alias(config.backups,sources[0]);assert alias['bindings']['helper']['ref']==str(CODE/'history.py')
        held=home/'held-original-generation'
        if sources[0].exists() and not held.exists():h.init.publish_exclusive(sources[0],held)
        assert held.exists() and not sources[0].exists()
        restored=home/'application-restore'
        if 'alias-restore' not in state['completed']:
            os.environ['LATTICE_DATA_DIR']=str(live)
            command('installed-native-restore',[str(Path(sys.executable)),'-B','-m','lattice.cli','restore',str(sources[0]),'--to',str(restored),'--json'],reuse=True)
            with sqlite3.connect((restored/'lattice.sqlite3').as_uri()+'?mode=ro&immutable=1',uri=True) as db:
                assert db.execute('SELECT title,purpose FROM projects').fetchall()==[('C retained synthetic truth','independent historical recovery oracle')]
            count=0
            for number in range(files):
                path=restored/'acceptance/scalable-fixture'/str(number//512)/('file-'+str(number))
                assert path.read_bytes()==hashlib.sha256(('C-known-file:'+str(number)).encode()).digest()
                # Native capture privately normalizes live modes. Historical
                # recovery preserves the finalized original snapshot's modes.
                original=held/'acceptance/scalable-fixture'/str(number//512)/('file-'+str(number))
                assert path.stat().st_mode&0o777==original.stat().st_mode&0o777
                count+=1
            assert oracle.digest(restored/'acceptance/scalable-fixture/large.bin')==oracle.digest(live/'acceptance/scalable-fixture/large.bin')
            done('alias-restore',independent_original_files_checked=count)
        update(phase='qualified-synthetic-only',active=None,remaining=[],original_fixture_preserved=str(held),
               result={'declared_files':p['file_count'],'native_original_address':str(sources[0]),'source_sha256':oracle.digest(home/'request.json'),
                       'production_available':False,'installed_cloud_C_complete':False})
    return state


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--home',type=Path,required=True)
    parser.add_argument('--files',type=int,default=100001)
    parser.add_argument('--large-mib',type=int,default=64)
    args=parser.parse_args()
    if not 8<=args.files<=200000 or not 0<=args.large_mib<=64:parser.error('bounded synthetic population required')
    try:
        print(json.dumps(journey(args.home,args.files,args.large_mib),sort_keys=True),flush=True)
    except Exception as error:
        status=args.home/'status.json'
        if status.exists():
            saved=document(status)
            saved.update(phase='failed',error=type(error).__name__+': '+str(error),failed_stage=saved.get('active'),updated_at=time.strftime('%Y%m%dT%H%M%S'))
            h.ev.atomic_json(status,saved)
        raise


if __name__=='__main__':main()
