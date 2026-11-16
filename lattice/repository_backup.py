"""Qualified Backup/5 baseline import and source-independent semantic recovery.

A baseline pays one full independent source validation and native admission. Its
proof transfers only over exact, independently read-back bytes and complete
membership. This is not a warm online producer or an installed protection claim.
"""
from __future__ import annotations

from collections.abc import Mapping
from contextlib import closing
from pathlib import Path
import os
import sqlite3
import time

from .canonical import canonical_bytes
from .repository_checkpoint import connect
from .repository_verification import verify_namespace
from .snapshot_repository import atomic, document, identity, sha, stage_verified
from .snapshot_index import InventoryLimits
from . import snapshot_verification, repository_verification
from .snapshot_verification import (ValidationLimits, verify_snapshot_v5,
    verify_historical_restore, stream_rows, path_name)


class _Membership(Mapping):
    """Complete disk-backed membership; never materialize a production file map."""
    def __init__(self, db):
        self.db = db

    def __iter__(self):
        return (row[0] for row in self.db.execute('SELECT path FROM membership ORDER BY path'))

    def __len__(self):
        return self.db.execute('SELECT count(*) FROM membership').fetchone()[0]

    def __getitem__(self, name):
        row = self.db.execute('SELECT digest,size FROM membership WHERE path=?', (name,)).fetchone()
        if row is None:
            raise KeyError(name)
        return row

    def items(self):
        return ((name, (digest, size)) for name, digest, size in self.db.execute('SELECT * FROM membership ORDER BY path'))


class RepositoryBackups:
    def __init__(self, checkpoints, *, validation_limits=ValidationLimits()):
        self.store = checkpoints
        self.limits = validation_limits

    def import_snapshot(self, job, source, *, baseline=None, operation_lease=None):
        if not job or not job.isalnum() or len(job) > 64:
            raise ValueError('alphanumeric job identity required')
        with self.store.repo.operation(operation_lease) as lease:
            try:
                return self._import_snapshot(job, source, baseline=baseline, operation_lease=lease)
            except BaseException as error:
                home = self.store.repo.control / ('semantic-' + job)
                home.mkdir(mode=0o700, exist_ok=True)
                atomic(home/'status.json', {'phase':'failed','failure':{
                    'type':type(error).__name__,'message':str(error)},
                    'completed_native_units_retained':True})
                raise

    def _import_snapshot(self, job, source, *, baseline=None, operation_lease=None):
        """Import an immutable, independently qualified Backup/5 generation.

        Caller retains any external source/volume hold. No live Store, source
        writes, migrations, pruning, or implicit legacy-format reinterpretation.
        Failed import retains native units and the previous selected checkpoint.
        """
        source = Path(source).absolute()
        home = self.store.repo.control / ('semantic-' + job)
        if not job.isalnum() or len(job) > 64:
            raise ValueError('alphanumeric job identity required')
        home.mkdir(mode=0o700, exist_ok=True)
        started = time.monotonic()
        atomic(home/'status.json', {'phase':'independent-source-validation','source':str(source)})
        conclusion = verify_snapshot_v5(source, limits=self.limits, spool_directory=home)
        validation_seconds = time.monotonic()-started
        manifest = document(source/'snapshot.json')
        if sha(canonical_bytes(manifest)) != conclusion['manifest_sha256']:
            raise OSError('qualified source manifest changed')
        binding = {'source_manifest_sha256':conclusion['manifest_sha256'], 'baseline':baseline,
                   'repository_id':self.store.repo.repository_id, 'validation_limits':vars(self.limits)}
        request = home/'request.json'
        if request.exists() and document(request) != binding:
            raise OSError('semantic import resume binding differs')
        if not request.exists():
            atomic(request, binding)
        with closing(connect(home/'membership.sqlite3', self.store.catalog_bytes)) as db:
            db.execute('CREATE TABLE IF NOT EXISTS membership(path TEXT PRIMARY KEY,digest TEXT,size INTEGER)')
            # Validated stream bytes, not a caller-supplied producer delta, are
            # the complete namespace oracle. Publication rejects extra old paths.
            db.execute('DELETE FROM membership')
            for row in stream_rows(source,'inventory.jsonl',manifest['inventory'],self.limits):
                db.execute('INSERT INTO membership VALUES(?,?,?)',(row['path'],row['sha256'],row['byte_count']))
            for name, expected in (('snapshot.json',(conclusion['manifest_sha256'],None)),
                                   ('inventory.jsonl',(manifest['inventory']['sha256'],manifest['inventory']['byte_count']))):
                observed = identity(source/name)
                if observed[0] != expected[0] or expected[1] is not None and observed[1] != expected[1]:
                    raise OSError('qualified source metadata changed')
                db.execute('INSERT INTO membership VALUES(?,?,?)',(name,*observed))
            db.commit()
            membership = _Membership(db)
            def qualify(body):
                # Reconstruct the graph independently before minting semantic
                # authority; all new payload units have native logical readback.
                verify_namespace(self.store,body,expected=membership)
                binding = {'checkpoint_sha256':sha(canonical_bytes(body)),
                           'validation_limits':vars(self.limits),
                           'validator_sha256':{name:identity(Path(path))[0] for name,path in (
                               ('semantic',__file__),
                               ('source',snapshot_verification.__file__),
                               ('namespace',repository_verification.__file__))}}
                qualification = {'contract_version':'LatticeRepositorySemantics/1.0',
                        'basis':'independent Backup/5 schema-ledger-admission validation transferred by exact complete namespace and native logical readback',
                        'source_conclusion':conclusion, 'validation_binding':binding,
                        'inherited_bytes_freshly_verified':False}
                retained = home/'qualification.json'
                if retained.exists():
                    previous = document(retained)
                    # Revalidate source and complete namespace on every attempt,
                    # but preserve the original observation epoch. A changed
                    # meaningful proof needs a new job, not a rewritten intent.
                    if {k:v for k,v in previous.items() if k != 'validated_epoch'} != qualification:
                        raise OSError('semantic qualification resume binding differs')
                    return previous
                qualification['validated_epoch'] = time.time()
                atomic(retained,qualification)
                return qualification
            result = self.store.publish(job, ((name,source/name,digest,size) for name,(digest,size) in membership.items()),
                                        baseline=baseline,expected=membership,qualify=qualify,operation_lease=operation_lease)
        atomic(home/'status.json', {'phase':'complete','snapshot':result['snapshot'],
             'independent_source_validation_seconds':validation_seconds,
             'total_seconds':time.monotonic()-started,'result':result})
        return result

    def compact(self, job, snapshot, *, operation_lease=None):
        """Construct a qualified unselected parent-free Backup/5 candidate.

        Use existing resumable raw recovery and full independent validation;
        do not infer semantics from a copied qualification or namespace alone.
        This deliberately pays a raw materialization, not a detached restore.
        Consumer migration and selection/retirement are separate operations.
        """
        from .repository_checkpoint import materialization_producer_binding
        from .snapshot_repository import exact_id
        from .snapshot_verification import verified_repository_baseline
        if not job or not job.isalnum() or len(job) > 64:
            raise ValueError('alphanumeric job identity required')
        snapshot = exact_id(snapshot)
        repo = self.store.repo
        with repo.operation(operation_lease) as lease:
            home = repo.control / ('semantic-compact-' + job)
            if home.is_symlink():
                raise OSError('redirected semantic compaction home')
            home.mkdir(mode=0o700, exist_ok=True)
            try:
                if self.store.selected() != snapshot:
                    raise OSError('compaction source is not the selected checkpoint')
                atomic(home/'status.json', {'phase':'source-validation','source_snapshot':snapshot,
                    'selection_updated':False,'retirement_authorized':False})
                source = verified_repository_baseline(self.store, snapshot, limits=self.limits)
                binding = {'contract_version':'LatticeBackupCompactionRequest/1.0',
                    'repository_id':repo.repository_id, 'source_snapshot':snapshot,
                    'source_checkpoint_sha256':sha(canonical_bytes(source)),
                    'validation_limits':vars(self.limits), 'repository_limits':vars(repo.limits),
                    'producer_sha256':materialization_producer_binding()}
                request = home/'request.json'
                if request.exists():
                    if document(request) != binding:
                        raise OSError('semantic compaction resume binding differs')
                else:
                    atomic(request,binding)
                atomic(home/'status.json', {'phase':'resumable-source-materialization',
                    'source_snapshot':snapshot, 'raw_operation':str(home/'.raw.repository-restore'),
                    'selection_updated':False, 'retirement_authorized':False})
                recovered = self.materialize(snapshot,home/'raw')
                conclusion = recovered['conclusion']
                # Exact Backup/5 bytes bind its seal, SQLite ceiling, pending
                # requests, admissions and completed rounds. No capture occurs.
                if (conclusion['manifest_sha256'] != source['semantic_qualification']['source_conclusion']['manifest_sha256']
                        or conclusion.get('capture_verified') is not True):
                    raise OSError('compaction independently recovered Backup/5 boundary differs')
                manifest = document(home/'raw/snapshot.json')
                with closing(connect(home/'membership.sqlite3',self.store.catalog_bytes)) as db:
                    db.execute('CREATE TABLE IF NOT EXISTS membership(path TEXT PRIMARY KEY,digest TEXT,size INTEGER)')
                    db.execute('DELETE FROM membership')
                    for row in stream_rows(home/'raw','inventory.jsonl',manifest['inventory'],self.limits):
                        db.execute('INSERT INTO membership VALUES(?,?,?)',(row['path'],row['sha256'],row['byte_count']))
                    for name in ('snapshot.json','inventory.jsonl'):
                        db.execute('INSERT INTO membership VALUES(?,?,?)',(name,*identity(home/'raw'/name)))
                    db.commit()
                    membership = _Membership(db)
                    def qualify(body):
                        verify_namespace(self.store,body,expected=membership)
                        qualification = {'contract_version':'LatticeRepositorySemantics/1.0',
                            'basis':'independent source-free Backup/5 validation and exact complete parent-free namespace',
                            'source_conclusion':conclusion,
                            'validation_binding':{'checkpoint_sha256':sha(canonical_bytes(body)),
                                'validation_limits':vars(self.limits),
                                'validator_sha256':{name:identity(Path(path))[0] for name,path in (
                                    ('semantic',__file__),('source',snapshot_verification.__file__),
                                    ('namespace',repository_verification.__file__))}},
                            'inherited_bytes_freshly_verified':False}
                        retained = home/'qualification.json'
                        if retained.exists():
                            previous = document(retained)
                            if {k:v for k,v in previous.items() if k != 'validated_epoch'} != qualification:
                                raise OSError('compaction qualification resume binding differs')
                            return previous
                        qualification['validated_epoch'] = time.time()
                        atomic(retained,qualification)
                        return qualification
                    atomic(home/'status.json', {'phase':'parent-free-construction','source_snapshot':snapshot,
                        'raw_result':recovered, 'selection_updated':False,'retirement_authorized':False})
                    result = self.store.compact(job,snapshot,expected=membership,qualify=qualify,operation_lease=lease)
                atomic(home/'result.json',result)
                atomic(home/'status.json',{'phase':'complete','result':result,
                    'raw_backup_verified':True,'lattice_detachment_verified':False})
                return result
            except BaseException as error:
                atomic(home/'status.json',{'phase':'failed','failure':{'type':type(error).__name__,'message':str(error)},
                    'source_snapshot':snapshot,'completed_units_retained':True,
                    'selection_updated':False,'retirement_authorized':False})
                raise

    def materialize(self, snapshot, destination, *, resume=None):
        """Resumable raw Backup/5 recovery, qualified before publication."""
        import shutil
        destination = Path(os.path.abspath(destination))
        home = destination.with_name('.' + destination.name + '.repository-restore')
        if home.is_symlink() or destination.resolve() != destination:
            raise OSError('redirected materialization path')
        body = self.store.load(snapshot)
        semantic = body.get('semantic_qualification')
        if not semantic or semantic.get('contract_version') != 'LatticeRepositorySemantics/1.0':
            raise OSError('checkpoint has no independent Lattice semantic qualification')
        metadata = home/'metadata'
        if metadata.is_symlink():
            raise OSError('redirected semantic metadata')
        metadata.mkdir(parents=True,exist_ok=True,mode=0o700)
        # Reconstruct layout only from hash-bound native metadata, never the old
        # source/catalog. Retained metadata is checked rather than downloaded again.
        for name in ('snapshot.json','inventory.jsonl','retained.jsonl'):
            entry = self.store.lookup(body['namespace'],name)
            if entry is None:
                raise OSError('semantic layout metadata missing')
            target = metadata/name
            expected = (entry['sha256'],entry['byte_count'])
            if target.exists() or target.is_symlink():
                if identity(target,self.store.repo.check) != expected:
                    raise OSError('retained semantic metadata differs')
            else:
                source = self.store.repo.dump(entry['snapshot'],entry['member'],max_bytes=max(1,entry['byte_count']))
                def copy(output):
                    with source.open('rb') as incoming:
                        shutil.copyfileobj(incoming,output,1024*1024)
                stage_verified(target,expected,copy,check=self.store.repo.check)
        manifest = document(metadata/'snapshot.json')
        if sha(canonical_bytes(manifest)) != semantic['source_conclusion']['manifest_sha256']:
            raise OSError('restored semantic manifest binding differs')
        with closing(connect(home/'layout.sqlite3',self.store.catalog_bytes)) as layout:
            layout.executescript('CREATE TEMP TABLE modes(path TEXT PRIMARY KEY,mode INTEGER); CREATE TEMP TABLE dirs(path TEXT PRIMARY KEY);')
            for row in stream_rows(metadata,'inventory.jsonl',manifest['inventory'],self.limits):
                layout.execute('INSERT INTO modes VALUES(?,?)',(path_name(row['path'],self.limits),row['mode']))
            for row in stream_rows(metadata,'retained.jsonl',manifest['streams']['retained.jsonl'],self.limits):
                if row['kind'] == 'directory':
                    layout.execute('INSERT INTO dirs VALUES(?)',(path_name(row['path'],self.limits),))
            class Modes:
                def get(self,name,default):
                    row = layout.execute('SELECT mode FROM modes WHERE path=?',(name,)).fetchone()
                    return row[0] if row else default
            def qualify(root):
                return verify_snapshot_v5(root,limits=self.limits,spool_directory=self.store.repo.control)
            raw = self.store.restore(snapshot,destination,resume=resume,file_modes=Modes(),
                directories=(row[0] for row in layout.execute('SELECT path FROM dirs ORDER BY path')),
                configuration={'validation_limits':vars(self.limits)},qualify=qualify)
        return {'snapshot':snapshot,'operation':raw['operation'],
                'repository_integrity':raw['repository_integrity'],'raw_backup_verified':True,
                'lattice_detachment_verified':False,'conclusion':raw['qualification']}

    def restore(self, snapshot, raw_destination, destination):
        """Source-free detached recovery using the existing historical boundary."""
        raw = self.materialize(snapshot,raw_destination)
        from .snapshot import restore_snapshot
        structural_limits = InventoryLimits(document_bytes=self.limits.document_bytes,
            row_bytes=self.limits.row_bytes,path_bytes=self.limits.path_bytes,
            path_depth=self.limits.path_depth)
        restore_snapshot(Path(raw_destination),Path(destination),limits=structural_limits,
                         materialize_inventory=False)
        destination = Path(destination).absolute()
        with closing(sqlite3.connect((destination/'lattice.sqlite3').as_uri()+'?mode=ro',uri=True)) as db:
            db.execute('BEGIN')
            conclusion = verify_historical_restore(db,destination/'blobs',
                pointer=(destination/'acceptance/historical-restore.json').read_bytes(),
                limits=self.limits,spool_directory=self.store.repo.control)
        return {'snapshot':snapshot,'repository_integrity':raw['repository_integrity'],'lattice_detachment_verified':True,'conclusion':conclusion}
