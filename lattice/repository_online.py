"""Online native capture using the established Backup/5 semantic boundary.

Opaque old CAS remains in its exact admitted native member. Mutable diagnostic
extents and semantic inputs are observed anew. No worker or scheduler activation.
"""
from __future__ import annotations

from collections.abc import Mapping
from contextlib import closing
from dataclasses import asdict
import fcntl
import os
from pathlib import Path
import time
import uuid

from . import snapshot_capture as capture, snapshot_verification as verification
from .canonical import canonical_bytes, generated_object, stamp, strict_json_loads
from .durability import sync_directory
from .recovery_references import iter_referenced_blob_digests, _blob_refs
from .repository_backup import _Membership
from .repository_checkpoint import connect
from .repository_verification import verify_namespace
from .snapshot import _write_inventory, iter_inventory
from .snapshot_index import DEFAULT_LIMITS, JobResources
from .snapshot_repository import atomic, document, exact_id, identity, sha, stage_verified


class _Inherited(Mapping):
    """Disk-backed certificate intersection, never producer inventory authority."""
    def __init__(self, store, snapshot, home, limits):
        self.store, self.home, self.limits = store, home, limits
        self.db = connect(home/'inheritance.sqlite3', store.catalog_bytes)
        self.db.executescript('''CREATE TABLE IF NOT EXISTS baseline(path TEXT PRIMARY KEY,digest TEXT,size INTEGER,mode INTEGER,native TEXT,member TEXT,epoch REAL);
            CREATE TABLE IF NOT EXISTS baseline_leaves(path TEXT PRIMARY KEY,leaf_sha256 TEXT);
            CREATE TABLE IF NOT EXISTS chosen(path TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS inventory(path TEXT PRIMARY KEY,digest TEXT,size INTEGER,mode INTEGER);''')
        if snapshot is None:
            return
        body = verification.verified_repository_baseline(store,exact_id(snapshot),limits=limits)
        semantic = body.get('semantic_qualification')
        if not semantic or semantic.get('contract_version') != 'LatticeRepositorySemantics/1.0':
            raise OSError('baseline has no independent semantic qualification')
        for name in ('snapshot.json', 'inventory.jsonl'):
            entry = store.lookup(body['namespace'], name)
            if entry is None:
                raise OSError('baseline semantic metadata missing')
            self.fetch(entry, home/name)
        manifest = document(home/'snapshot.json')
        if sha(canonical_bytes(manifest)) != semantic['source_conclusion']['manifest_sha256']:
            raise OSError('baseline semantic manifest differs')
        for row in verification.stream_rows(home,'inventory.jsonl',manifest['inventory'],limits):
            self.db.execute('INSERT OR REPLACE INTO inventory VALUES(?,?,?,?)', (row['path'],row['sha256'],row['byte_count'],row['mode']))
        for entry in store.entries(body['namespace']):
            name = entry['path']
            self.db.execute('INSERT OR REPLACE INTO baseline_leaves VALUES(?,?)',(name,sha(canonical_bytes(entry))))
            if name in ('snapshot.json','inventory.jsonl'):
                continue
            observed = self.db.execute('SELECT digest,size,mode FROM inventory WHERE path=?', (name,)).fetchone()
            if observed is None or observed[:2] != (entry['sha256'],entry['byte_count']):
                raise OSError('baseline inventory/namespace differs')
            self.db.execute('INSERT OR REPLACE INTO baseline VALUES(?,?,?,?,?,?,?)',
                (name,*observed,entry['snapshot'],entry['member'],entry['verified_epoch']))
        if self.db.execute('SELECT path FROM inventory EXCEPT SELECT path FROM baseline').fetchone():
            raise OSError('baseline inventory membership differs')
        self.db.commit()

    def fetch(self, entry, target):
        expected = entry['sha256'], entry['byte_count']
        def write(output):
            dumped = self.store.repo.dump(entry['snapshot'],entry['member'],max_bytes=entry['byte_count']+1)
            with dumped.open('rb') as source:
                while block := source.read(1024*1024):
                    self.store.repo.check()
                    output.write(block)
        stage_verified(target, expected, write, check=self.store.repo.check)

    def choose(self, name):
        address = capture._address(name)
        row = self.db.execute('SELECT digest,size,mode,native,member,epoch FROM baseline WHERE path=?', (name,)).fetchone()
        if address is None or row is None or row[0] != address:
            return None
        self.db.execute('INSERT OR IGNORE INTO chosen VALUES(?)', (name,))
        return row

    def __iter__(self):
        return (r[0] for r in self.db.execute('SELECT path FROM chosen ORDER BY path'))

    def __len__(self):
        return self.db.execute('SELECT count(*) FROM chosen').fetchone()[0]

    def __getitem__(self, name):
        row = self.db.execute('SELECT digest,size,mode FROM baseline JOIN chosen USING(path) WHERE path=?', (name,)).fetchone()
        if row is None:
            raise KeyError(name)
        return row

    def items(self):
        return ((name,(h,size,mode)) for name,h,size,mode in self.db.execute('SELECT path,digest,size,mode FROM baseline JOIN chosen USING(path) ORDER BY path'))


def _exact_deletions(current, inherited, membership):
    """Join the retained completed census/closure to every exact baseline leaf.

    A missing read or unfinished enumeration is never a removal instruction.
    The current manifest has already passed independent semantic validation;
    the retained census is a separate completeness oracle for interval files.
    """
    if not all(current.get(key) for key in ('census_done','refs_done','copy_completed_at','repository_ready')):
        raise OSError('complete retained census and recovery closure required for removals')
    if current.db.execute("SELECT 1 FROM files WHERE kind='file' AND completed_at IS NULL LIMIT 1").fetchone():
        raise OSError('unfinished retained file cannot authorize removals')
    expected = membership.db
    expected.executescript('''CREATE TABLE IF NOT EXISTS retained_census(path TEXT PRIMARY KEY,digest TEXT,size INTEGER);
        CREATE TABLE IF NOT EXISTS baseline_leaves(path TEXT PRIMARY KEY,leaf_sha256 TEXT);
        DELETE FROM retained_census; DELETE FROM baseline_leaves;''')
    expected.executemany('INSERT INTO retained_census VALUES(?,?,?)',current.db.execute(
        "SELECT path,sha256,byte_count FROM files WHERE kind='file'"))
    if expected.execute('SELECT * FROM retained_census EXCEPT SELECT * FROM membership').fetchone():
        raise OSError('current membership omits or changes retained census member')
    expected.executemany('INSERT INTO baseline_leaves VALUES(?,?)',inherited.db.execute('SELECT * FROM baseline_leaves'))
    expected.commit()
    return expected.execute('''SELECT baseline_leaves.path,leaf_sha256 FROM baseline_leaves
        LEFT JOIN membership USING(path) WHERE membership.path IS NULL ORDER BY baseline_leaves.path''')


class _Capture(capture.Capture):
    def inherited_file(self, relative):
        row = self.inheritance.choose(relative)
        return row[:2] if row else None

    def resolve(self, digest):
        """Materialize only semantic inputs that an existing interpreter requests."""
        name = 'blobs/'+digest[:2]+'/'+digest
        target = self.staging/name
        if target.is_file():
            if identity(target,self.check)[0] != digest:
                raise OSError('retained semantic input changed')
            return target
        # Materialize semantic input in the existing work spool, then use the
        # same intent/charge boundary as finite-extent capture publication.
        temporary = self.work/('semantic-'+uuid.uuid4().hex)
        with self.working_file(temporary):
            old = self.inheritance.choose(name)
            if old:
                self.inheritance.fetch({'sha256':old[0],'byte_count':old[1],'snapshot':old[3],'member':old[4]},temporary)
                os.chmod(temporary,old[2])
                size = old[1]
                self.metrics['inherited_semantic_files_read'] += 1
                self.metrics['inherited_semantic_bytes_read'] += old[1]
            else:
                source = self.source/name
                info = source.stat(follow_symlinks=False)
                _, size = capture.copy_extent(source,temporary,capture._identity(info),self.check,expected_sha=digest)
            self.publish_file(temporary,target,size)
        return target

    def references(self):
        if self.get('refs_done'):
            return
        self.phase('recovery-membership')
        with closing(capture._ro(self.staging/'lattice.sqlite3')) as db:
            for digest in iter_referenced_blob_digests(db,self.staging/'blobs',limits=self.rows,
                    spool_directory=self.work,blob_resolver=self.resolve):
                self.db.execute('INSERT OR IGNORE INTO refs VALUES(?)',(digest,))
                name = 'blobs/'+digest[:2]+'/'+digest
                if self.db.execute('SELECT 1 FROM files WHERE path=?',(name,)).fetchone() is None:
                    old = self.inheritance.choose(name)
                    if old:
                        self.db.execute('INSERT INTO files(path,kind,identity,observed_at,source_path) VALUES(?,?,?,?,?)',
                            (name,'file',canonical_bytes(None),stamp(),None))
                    else:
                        self.remember(name,'file',self.source/name)
                self.check()
            # Existing admission construction consumes active controls/chunks,
            # including input and sidecars. Completed opaque output stays native.
            for table in ('attempts','run_attempts'):
                for attempt in capture._active(db,table,self.rows):
                    subject = 'attempt' if table == 'attempts' else 'durable-run-attempt'
                    for event in verification.bounded_rows(db,'events',self.validation_limits,
                            'WHERE subject_type=? AND subject_id=? ORDER BY seq',(subject,attempt)):
                        for digest in _blob_refs(strict_json_loads(event['payload_json'])):
                            self.resolve(digest)
        self.put('refs_done',True)
        self.barrier()

    def prepare(self):
        self.seal()
        if self.get('repository_ready'):
            if identity(self.staging/'snapshot.json')[0] != self.get('repository_ready'):
                raise OSError('retained online manifest changed')
            return
        start = time.monotonic()
        self.census()
        self.metrics['diagnostic_census_seconds'] = time.monotonic()-start
        self.references()
        start = time.monotonic()
        self.copy_files()
        self.metrics['finite_extent_copy_seconds'] = time.monotonic()-start
        self.inheritance.db.commit()
        streams = self.streams()
        # This is a sparse semantic view, not an old-format payload snapshot.
        # Its inventory is a union of freshly hashed local files and exact CAS
        # certificates from the independent baseline namespace/inventory join.
        self.db.execute('CREATE TABLE IF NOT EXISTS membership(path TEXT PRIMARY KEY,digest TEXT,size INTEGER,mode INTEGER)')
        self.db.execute('DELETE FROM membership')
        for row in iter_inventory(self.staging,limits=self.rows):
            self.db.execute('INSERT INTO membership VALUES(?,?,?,?)',(row['path'],row['sha256'],row['byte_count'],row['mode']))
        for name,(h,size,mode) in self.inheritance.items():
            self.db.execute('INSERT OR IGNORE INTO membership VALUES(?,?,?,?)',(name,h,size,mode))
        temp = self.work/('inventory-'+uuid.uuid4().hex)
        temp.mkdir(mode=0o700)
        inventory = _write_inventory(temp,({'path':p,'sha256':h,'byte_count':s,'mode':m}
            for p,h,s,m in self.db.execute('SELECT * FROM membership ORDER BY path')),limits=self.rows)
        self.publish_file(temp/'inventory.jsonl',self.staging/'inventory.jsonl',inventory['byte_count'])
        sync_directory(self.staging)
        binding, sealed = self.get('binding'),self.get('sealed')
        envelope = generated_object(kind='lattice-backup',schema_name='lattice-backup',schema_version=5,
            subject='lattice:canonical-runtime-state',role='snapshot',artifact_id=self.get('artifact_id'),
            generated_at=self.get('created_at'),sources=[
                {'ref':'snapshot:lattice.sqlite3','revision':None,'sha256':sealed['sha256']},
                {'ref':'snapshot:inventory.jsonl','revision':None,'sha256':inventory['sha256']},
                {'ref':'lattice:online-producer','revision':binding['producer_sha256'],'sha256':None},
                {'ref':'lattice:online-config','revision':None,'sha256':sha(canonical_bytes(binding))}])
        manifest = {'contract_version':'LatticeBackup/5.0','generated_object':envelope,
            'reason':binding['reason'],'source_data_root':str(self.source),'generation_binding':binding,
            'database':sealed,'inventory':inventory,'streams':streams,'schema_version':self.get('schema_version'),
            'active_work':self.get('active_work'),'capture':{
                'semantics':'sealed-sqlite-and-interval-retention','sealed_at':self.get('sealed_at'),
                'sealed_epoch':self.get('sealed_epoch'),'sealed_at_utc':self.get('sealed_at_utc'),
                'sealed_clock_basis':self.get('sealed_clock_basis'),'retained_started_at':self.get('created_at'),
                'census_completed_at':self.get('census_completed_at'),'retained_completed_at':self.get('copy_completed_at'),
                'concurrent_creations_exhaustive':False,'raw_history_accepted':False,'native_continuation_qualified':False,
                'admission_contract':capture.ADMISSION_CONTRACT}}
        atomic(self.staging/'snapshot.json',manifest)
        self.put('repository_ready',sha(canonical_bytes(manifest)))
        self.barrier()


def create_repository_capture(checkpoints, job, data_root, *, baseline=None, reason,
        source_revision=None, limits=capture.CaptureLimits(), row_limits=DEFAULT_LIMITS,
        validation_limits=verification.ValidationLimits(), operation_lease=None):
    with checkpoints.repo.operation(operation_lease) as lease:
        return _create_repository_capture(checkpoints, job, data_root, baseline=baseline, reason=reason,
            source_revision=source_revision, limits=limits, row_limits=row_limits,
            validation_limits=validation_limits, operation_lease=lease)


def _create_repository_capture(checkpoints, job, data_root, *, baseline, reason,
        source_revision, limits, row_limits, validation_limits, operation_lease):
    """Seal online state and publish finite new bytes over an exact native root.

    Holds the existing source maintenance exclusion through native publication.
    Resume is the same job; source identity/code/config/baseline changes refuse.
    No service, Store initialization, migration, cleanup or pruning is performed.
    """
    if not job or not job.isalnum() or len(job)>64:
        raise ValueError('alphanumeric capture job identity required')
    source = Path(data_root).expanduser().resolve(strict=True)
    if (source/'lattice.sqlite3').is_symlink():
        raise OSError('source database redirected')
    home = checkpoints.repo.control/('online-'+job)
    if any(home.is_relative_to(source/name) for name in capture.ROOTS):
        raise OSError('repository control is inside retained source content')
    home.mkdir(mode=0o700,parents=True,exist_ok=True)
    names = ('repository_online.py','snapshot_capture.py','snapshot_verification.py','repository_backup.py',
        'repository_checkpoint.py','repository_verification.py','snapshot_repository.py','repository_operation.py')
    source_info,db_info = source.stat(),(source/'lattice.sqlite3').stat()
    binding = {'source':str(source),'source_identity':[source_info.st_dev,source_info.st_ino,db_info.st_dev,db_info.st_ino],
        'baseline':baseline,'repository_id':checkpoints.repo.repository_id,'reason':reason,'source_revision':source_revision,
        'limits':asdict(limits),'row_limits':asdict(row_limits),'validation_limits':asdict(validation_limits),
        'code_sha256':{name:identity(Path(__file__).with_name(name))[0] for name in names}}
    request = home/'request.json'
    if request.exists() and document(request) != binding:
        raise OSError('online repository resume binding differs')
    if not request.exists():
        atomic(request,binding)
    lock = os.open(source/'snapshot-maintenance.lock',os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW,0o600)
    current = inherited = None
    started = time.monotonic()
    try:
        try:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError('another snapshot is active') from error
        with JobResources(max_spool_bytes=limits.max_spool_bytes,
                deadline=time.monotonic()+limits.deadline_seconds,cancel=checkpoints.repo.cancel).activate():
            inherited = _Inherited(checkpoints,baseline,home,validation_limits)
            pointer = home/'capture.json'
            resume = Path(document(pointer)['staging']) if pointer.exists() else None
            current = _Capture(source,home,resume,limits,row_limits,reason,source_revision,
                payload_scratch=getattr(checkpoints.repo, 'payload_scratch', None))
            if resume is None:
                atomic(pointer,{'staging':str(current.staging)})
            current.inheritance,current.validation_limits = inherited,validation_limits
            metrics = current.get('online_metrics',{'inherited_semantic_files_read':0,'inherited_semantic_bytes_read':0})
            current.metrics = metrics
            current.prepare()
            current.put('online_metrics',metrics)
            current.barrier()
            t = time.monotonic()
            conclusion = verification.verify_snapshot_v5(current.staging,limits=validation_limits,
                spool_directory=current.work,inherited_cas=inherited if baseline else None,
                repository_baseline=(checkpoints,baseline) if baseline else None)
            metrics['independent_semantic_validation_seconds'] = time.monotonic()-t
            manifest = document(current.staging/'snapshot.json')
            # Independent semantic validation consumed the complete inventory;
            # read it anew for the native namespace oracle, not a changed-row list.
            with closing(connect(home/'membership.sqlite3',checkpoints.catalog_bytes)) as expected:
                expected.execute('CREATE TABLE IF NOT EXISTS membership(path TEXT PRIMARY KEY,digest TEXT,size INTEGER)')
                expected.execute('DELETE FROM membership')
                for row in verification.stream_rows(current.staging,'inventory.jsonl',manifest['inventory'],validation_limits):
                    expected.execute('INSERT INTO membership VALUES(?,?,?)',(row['path'],row['sha256'],row['byte_count']))
                for name in ('snapshot.json','inventory.jsonl'):
                    expected.execute('INSERT INTO membership VALUES(?,?,?)',(name,*identity(current.staging/name)))
                expected.commit()
                membership = _Membership(expected)
                # Completed census/closure authorizes exact baseline removals;
                # the independent complete oracle still governs the new root.
                deletions = _exact_deletions(current,inherited,membership)
                def qualify(body):
                    verify_namespace(checkpoints,body,expected=membership)
                    value = {'contract_version':'LatticeRepositorySemantics/1.0',
                        'basis':'independent sparse Backup/5 schema-ledger-admission validation; exact inherited CAS certificates and complete native namespace comparison',
                        'source_conclusion':conclusion,'validation_binding':{
                            'checkpoint_sha256':sha(canonical_bytes(body)),'validation_limits':asdict(validation_limits),
                            'validator_sha256':binding['code_sha256'],'baseline':baseline},
                        'inherited_bytes_freshly_verified':False}
                    path = home/'qualification.json'
                    if path.exists():
                        retained = document(path)
                        if {k:v for k,v in retained.items() if k!='validated_epoch'} != value:
                            raise OSError('online semantic qualification resume binding differs')
                        return retained
                    value['validated_epoch'] = time.time()
                    atomic(path,value)
                    return value
                result = checkpoints.publish(job,((name,current.staging/name,h,size)
                    for name,(h,size) in membership.items()),deletions=deletions,
                    baseline=baseline,expected=membership,qualify=qualify,operation_lease=operation_lease)
            metrics['inherited_cas_files'] = len(inherited)
            metrics['inherited_cas_bytes'] = inherited.db.execute('SELECT coalesce(sum(size),0) FROM baseline JOIN chosen USING(path)').fetchone()[0]
            metrics['retained_census_files'] = current.db.execute("SELECT count(*) FROM files WHERE kind='file'").fetchone()[0]
            metrics['mutable_diagnostic_bytes'] = current.db.execute("SELECT coalesce(sum(byte_count),0) FROM files WHERE kind='file' AND path NOT LIKE 'blobs/%'").fetchone()[0]
            atomic(home/'status.json',{'phase':'complete','result':result,'metrics':metrics,'elapsed_seconds':time.monotonic()-started,
                'limits':'fixture unit only; production throughput and worker/operator supervision unproven'})
            return result
    except BaseException as error:
        atomic(home/'status.json',{'phase':'failed','failure':{'type':type(error).__name__,'message':str(error)},
            'completed_native_units_retained':True,'elapsed_seconds':time.monotonic()-started})
        raise
    finally:
        if current is not None:
            current.db.close()
            if current._status_paths is not None:
                current.resources.unregister(current._status_paths)
        if inherited is not None:
            inherited.db.close()
        os.close(lock)
