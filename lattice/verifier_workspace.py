"""Repository verifier work, with retained independent evidence.

The payload catalog already owns fresh readback directories and native dumps.
Only this verifier's synchronized conclusion authorizes their retirement; an
interrupted or failed attempt never does. This is not whole-import success.
Recovery work is retained unconditionally and has no payload disposal authority.
"""
from contextlib import ExitStack, contextmanager
import base64
from datetime import datetime
import gzip
import hashlib
import os
from pathlib import Path
import sqlite3
import uuid

from .canonical import canonical_bytes
from .durability import sync_directory
from .payload_scratch import PayloadScratch
from .snapshot_index import JobResources, current_resources, job_connect, resource_file


def object_envelope(kind, role, *, sources=None, binding=None):
    envelope = {'contract_version': 1, 'role': role, 'kind': kind,
                'schema': {'name': kind, 'version': 1},
                'artifact_id': 'artifact:' + str(uuid.uuid4()),
                'generated_at': datetime.now().strftime('%Y%m%dT%H%M%S'),
                'producer': {'name': 'lattice.verifier_workspace', 'version': '1.0.0'},
                'subject': 'repository verification workspace'}
    if sources is not None:
        envelope['sources'] = sources
    if binding is not None:
        envelope.update(binding=binding,
                        validator={'name': 'lattice.repository-verifiers', 'version': '1.0.0'}, result='pass')
        envelope['subject'] = binding['artifact_id']
    return envelope


def file_binding(path):
    h, size = hashlib.sha256(), 0
    with resource_file(path), Path(path).open('rb') as source:
        while raw := source.read(1024 * 1024):
            if job := current_resources():
                job.poll()
            h.update(raw)
            size += len(raw)
    return {'sha256': h.hexdigest(), 'byte_count': size}


@contextmanager
def observed_catalog(connection):
    """Register existing SQLite families without owning their connection.

    Catalog SQL gets the same VM callback as newly opened verifier databases.
    Reinstall the existing JobResources callback for job_connect connections;
    ordinary Checkpoints catalogs had no previous callback.
    """
    job = current_resources()
    if job is None:
        raise RuntimeError('verifier requires an active resource context')
    with ExitStack() as stack:
        for _, _, name in connection.execute('PRAGMA database_list'):
            if name:
                stack.enter_context(resource_file(name, sqlite=True))
        connection.set_progress_handler(job.progress, 1000)
        try:
            yield
        except sqlite3.Error:
            if job.pending_error is not None:
                cause, job.pending_error = job.pending_error, None
                raise cause from None
            raise
        finally:
            connection.set_progress_handler(connection.job.progress if hasattr(connection, 'job') else None, 1000)


def retire_verifier_workspace(repo, home, *, max_seconds=10):
    """Resume one completed conclusion, including loss before authorization.

    This never reruns verification or adopts an incomplete/foreign workspace.
    The caller selects an exact retained operation; ordinary payload drain can
    already resume scopes whose authority was synchronized before interruption.
    """
    from .snapshot_repository import document, identity, sha
    home = Path(home)
    if (home.parent != repo.control or home.is_symlink() or
            not home.name.startswith('verification-')):
        raise OSError('exact local verifier operation required')
    token = home.name.removeprefix('verification-')
    if len(token) != 32 or any(c not in '0123456789abcdef' for c in token):
        raise OSError('invalid verifier operation identity')
    for name in ('request.json', 'conclusion.json', 'membership.jsonl.gz', 'native-inputs.jsonl'):
        if (home/name).is_symlink():
            raise OSError('redirected verifier evidence')
    request = document(home/'request.json')
    if (request.get('workspace_mode') == 'retained-recovery'
            or request.get('inputs', {}).get('recovery') is True):
        raise OSError('retained recovery verifier workspace cannot be retired')
    record = document(home/'conclusion.json')
    if (record.get('contract_version') != 'LatticeVerifierConclusion/1.0'
            or record.get('binding') != request or record.get('outcome') != 'success'
            or request['repository_id'] != repo.repository_id
            or request['workspace_helper_sha256'] != identity(__file__)[0]):
        raise OSError('verifier conclusion binding differs')
    name = request['verifier']['path']
    if (name not in ('repository_verification.py', 'snapshot_verification.py')
            or request['verifier']['sha256'] != identity(Path(__file__).with_name(name))[0]
            or request['native_binary_sha256'] != identity(repo.binary)[0]):
        raise OSError('verifier/native producer differs')
    if record['membership'] != file_binding(home/'membership.jsonl.gz'):
        raise OSError('complete verifier membership evidence differs')
    if {k:record['native_inputs'][k] for k in ('sha256','byte_count')} != file_binding(home/'native-inputs.jsonl'):
        raise OSError('verifier native input evidence differs')
    if record['native_anchor'] is None:
        raise OSError('no actual native snapshot anchors this conclusion')
    job = current_resources() or JobResources(max_spool_bytes=repo.limits.catalog_bytes)
    with job.activate(), repo.operation(getattr(repo, '_operation', None)), closing_scratch(repo, token, request) as scratch, observed_catalog(scratch.db):
        workspace = repo.control/('readback-'+token)
        # created() compares the original identity; it cannot adopt replacements.
        # An already-retired root is handled by existing exact-path drain.
        if workspace.exists():
            scratch.created(workspace)
            scratch.ready(workspace)
        scratch.authorize({'outcome':'success', 'binding':request,
            'receipt_sha256':sha(canonical_bytes(record)), 'request_sha256':sha(canonical_bytes(request)),
            'repository_id':repo.repository_id, 'snapshot':record['native_anchor'],
            'checkpoint_sha256':request['inputs']['checkpoint_sha256']})
        return scratch.retire(max_seconds=max_seconds)


@contextmanager
def closing_scratch(repo, token, binding):
    scratch = PayloadScratch(repo.path, repo.control, 'backup-'+token, binding, repo._operation)
    try:
        yield scratch
    finally:
        scratch.close()


class VerifierWorkspace:
    def __init__(self, repo, verifier, inputs, max_bytes, *, recovery=False):
        from .snapshot_repository import identity, sha
        from . import snapshot_index, canonical, payload_scratch, snapshot_repository
        self.repo, self.verifier = repo, Path(verifier)
        self.recovery = recovery
        self.token = uuid.uuid4().hex
        self.binding = {'contract_version': 'LatticeVerifierWorkspace/1.0',
                        'repository_id': repo.repository_id,
                        'verifier': {'path': self.verifier.name, 'sha256': identity(self.verifier)[0]},
                        'workspace_helper_sha256': identity(__file__)[0],
                        'resource_adapter_sha256': identity(snapshot_index.__file__)[0],
                        'support_sha256': {Path(module.__file__).name: identity(module.__file__)[0]
                                           for module in (canonical, payload_scratch, snapshot_repository)},
                        'native_binary_sha256': identity(repo.binary)[0],
                        'workspace_mode': 'retained-recovery' if recovery else 'recomputable',
                        'lifecycle': ('retained recovery evidence; no retirement authority' if recovery else
                                      'recomputable only after synchronized complete independent conclusion'),
                        'inputs': inputs}
        self.binding['generated_object'] = object_envelope('repository-verifier-workspace', 'snapshot', sources=[
            {'ref': str(path), 'revision': None, 'sha256': identity(path)[0]}
            for path in (self.verifier, Path(__file__), Path(snapshot_index.__file__))])
        self.request_sha256 = sha(canonical_bytes(self.binding))
        self.max_bytes = max_bytes

    def __enter__(self):
        from .snapshot_repository import atomic
        self.stack = ExitStack()
        try:
            job = current_resources()
            if job is None:
                job = JobResources(max_spool_bytes=self.max_bytes)
                self.stack.enter_context(job.activate())
            self.job = job
            self.scratch = None
            if not self.recovery:
                # Borrow existing ownership explicitly; never acquire after a
                # catalog lock. Recovery reads need no mutation/disposal lease.
                self.stack.enter_context(self.repo.operation(getattr(self.repo, '_operation', None)))
                self.scratch = PayloadScratch(self.repo.path, self.repo.control,
                                              'backup-' + self.token, self.binding, self.repo._operation)
                self.stack.callback(self.scratch.close)
                self.stack.enter_context(observed_catalog(self.scratch.db))
            previous = getattr(self.repo, 'payload_scratch', None)
            self.repo.payload_scratch = self.scratch
            self.stack.callback(setattr, self.repo, 'payload_scratch', previous)
            self.path = self.repo.control / ('readback-' + self.token)
            if self.scratch is not None and not self.scratch.claim(self.path, 'readback'):
                raise OSError('verifier workspace is pre-existing/unclassified')
            # Classification is durable before any workspace allocation.
            self.home = self.repo.control / ('verification-' + self.token)
            from .allocation_retirement import before_effect
            before_effect((self.home, self.path), 'repository.verifier-workspace')
            self.home.mkdir(mode=0o700)
            atomic(self.home / 'request.json', self.binding)
            # The request binds retention before any readback/native contents.
            atomic(self.home / 'classification.json', {
                'workspace': str(self.path),
                'class': 'retained-recovery' if self.recovery else 'recomputable-on-success',
                'condition': ('no retirement authority' if self.recovery else
                    'all original assertions pass; complete membership and exact native read identities synchronized before retirement authority'),
                'failure_policy': 'retain all workspace and native outputs',
                'regeneration': 'rerun the bound verifier against the exact checkpoint/native snapshots and independent expected input retained in membership.jsonl.gz'})
            self.path.mkdir(mode=0o700)
            if self.scratch is not None:
                self.scratch.created(self.path)
            self.stack.enter_context(resource_file(self.home / 'native-inputs.jsonl'))
            self.native = self.stack.enter_context((self.home / 'native-inputs.jsonl').open('xb'))
            self.native_count = 0
            original = self.repo.dump
            def dump(snapshot, member, **kwargs):
                path = original(snapshot, member, **kwargs)
                # These metadata outputs stay allocated through this phase.
                # Refcounts deduplicate an enclosing verifier's same paths.
                self.stack.enter_context(resource_file(path))
                self.native.write(canonical_bytes({'snapshot': snapshot, 'member': member,
                                                  **file_binding(path)}) + b'\n')
                self.native_count += 1
                return path
            self.repo.dump = dump
            self.stack.callback(setattr, self.repo, 'dump', original)
            return self
        except BaseException:
            if hasattr(self, 'job'):
                with self.job.reporting():
                    self.stack.close()
            else:
                self.stack.close()
            raise

    def database(self, name='seen.sqlite3'):
        return job_connect(self.path / name, spool=True)

    def conclude(self, db, conclusion, *, native_snapshot=None):
        """Keep every independent set/row, not merely producer counts/hashes."""
        from .snapshot_repository import atomic, sha
        db.commit()
        evidence = self.home / 'membership.jsonl.gz'
        self.stack.enter_context(resource_file(evidence))
        def value(item):
            return {'base64': base64.b64encode(item).decode('ascii')} if isinstance(item, bytes) else item
        with resource_file(evidence), evidence.open('xb') as target:
            with gzip.GzipFile(fileobj=target, mode='wb', mtime=0) as output:
                tables = list(db.execute("SELECT name,sql FROM sqlite_master WHERE type='table' ORDER BY name"))
                for name, sql in tables:
                    quoted = '"' + name.replace('"', '""') + '"'
                    output.write(canonical_bytes({'table': name, 'sql': sql}) + b'\n')
                    width = len(db.execute('PRAGMA table_info(' + quoted + ')').fetchall())
                    for row in db.execute('SELECT * FROM ' + quoted + ' ORDER BY ' + ','.join(str(i+1) for i in range(width))):
                        self.repo.check()
                        output.write(canonical_bytes({'table': name, 'row': [value(x) for x in row]}) + b'\n')
            target.flush()
            os.fsync(target.fileno())
        self.native.flush()
        os.fsync(self.native.fileno())
        self.job.poll(force=True)
        metrics = self.job.metrics()
        record = {'contract_version': 'LatticeVerifierConclusion/1.0', 'outcome': 'success',
                  'binding': self.binding, 'conclusion': conclusion,
                  'native_anchor': native_snapshot,
                  'membership': file_binding(evidence),
                  'native_inputs': {**file_binding(self.home / 'native-inputs.jsonl'), 'records': self.native_count},
                  'resources': metrics,
                  'observation': 'unavailable' if metrics['anonymous_observation_error'] else 'sampled',
                  'hard_total_job_cap': False}
        record['generated_object'] = object_envelope('repository-verifier-conclusion', 'attestation', binding={
            'artifact_id': self.binding['generated_object']['artifact_id'], 'sha256': self.request_sha256})
        atomic(self.home / 'conclusion.json', record)
        sync_directory(self.home)
        self.record = record

    def __exit__(self, kind, error, traceback):
        from .snapshot_repository import atomic, sha
        try:
            if kind is None and self.recovery:
                atomic(self.home / 'retirement.json', {'state': 'retained',
                    'reason': 'recovery evidence has no retirement authority'})
            elif kind is None and hasattr(self, 'record') and self.record['native_anchor'] is not None:
                # Caller has closed every connection before ready/authority.
                self.scratch.ready(self.path)
                self.scratch.authorize({'outcome': 'success', 'binding': self.binding,
                    'receipt_sha256': sha(canonical_bytes(self.record)),
                    'request_sha256': self.request_sha256,
                    'repository_id': self.repo.repository_id,
                    'snapshot': self.record['native_anchor'],
                    'checkpoint_sha256': self.binding['inputs']['checkpoint_sha256']})
                # Existing bounded drain can resume cleanup after interruption.
                try:
                    status = self.scratch.retire(max_seconds=10)
                except Exception as failure:
                    status = {'state': 'pending', 'error': {'type': type(failure).__name__, 'message': str(failure)}}
                atomic(self.home / 'retirement.json', status)
            elif kind is None and hasattr(self, 'record'):
                atomic(self.home / 'retirement.json', {'state': 'retained',
                    'reason': 'no actual native snapshot exists to anchor retirement authority'})
            elif kind is not None:
                with self.job.reporting():
                    atomic(self.home / 'failure.json', {'outcome': 'failed',
                        'error': {'type': kind.__name__, 'message': str(error)}, 'resources': self.job.metrics()})
        except BaseException as failure:
            with self.job.reporting():
                atomic(self.home / 'lifecycle-failure.json', {'outcome': 'unsettled',
                    'error': {'type': type(failure).__name__, 'message': str(failure)},
                    'resources': self.job.metrics()})
            raise
        finally:
            with self.job.reporting():
                self.stack.__exit__(kind, error, traceback)
        return False
