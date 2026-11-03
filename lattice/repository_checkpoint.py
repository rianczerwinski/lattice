"""Structurally shared repository namespaces and exact checkpoint recovery.

RepositoryCheckpoint/1 is deliberately distinct from LatticeBackup/5. It proves
namespace storage, not SQLite/ledger/admission semantics or detached startup.
The SQLite catalog is a rebuildable index of immutable native manifests.
"""
from __future__ import annotations

from contextlib import closing
import hashlib
import os
from pathlib import Path
import shutil
import sqlite3
import time
import uuid

from .canonical import canonical_bytes, generated_object, stamp, strict_json_loads, validate_generated_object_envelope
from .durability import sync_checkpoint, sync_directory
from .snapshot_index import checked_path, DEFAULT_LIMITS, SnapshotResourceRefusal
from .snapshot_repository import atomic, document, exact_id, identity, sha, stage_verified


def connect(path, limit):
    db = sqlite3.connect(path)
    db.executescript('PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; PRAGMA fullfsync=ON; PRAGMA cache_size=-2048; PRAGMA temp_store=FILE; PRAGMA mmap_size=0;')
    db.execute('PRAGMA max_page_count=' + str(max(1, limit // 4096)))
    return db


def path_key(name):
    checked_path(name, DEFAULT_LIMITS)
    return hashlib.sha256(name.encode()).hexdigest()


def batch_reference(receipt):
    return {key: receipt[key] for key in ('repository_id','snapshot','intent_sha256','verified_epoch','basis')}


class _SpooledMembership:
    """The complete external oracle as bound before native dispatch."""
    def __init__(self, db):
        self.db = db

    def items(self):
        return ((name, (digest, size)) for name, digest, size in
                self.db.execute('SELECT * FROM incoming_expected ORDER BY path'))


class Checkpoints:
    def __init__(self, repository, *, catalog_bytes=1024 * 1024 * 1024, scrub_metadata_records=4096):
        self.repo = repository
        self.catalog_bytes = catalog_bytes
        if type(scrub_metadata_records) is not int or scrub_metadata_records <= 0:
            raise ValueError('positive scrub metadata record bound required')
        self.scrub_metadata_records = scrub_metadata_records
        self.db = connect(repository.control / 'catalog.sqlite3', catalog_bytes)
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS nodes(digest TEXT PRIMARY KEY,raw BLOB NOT NULL);
            CREATE TABLE IF NOT EXISTS locations(digest TEXT,snapshot TEXT,member TEXT,size INTEGER,verified REAL,PRIMARY KEY(snapshot,member));
            CREATE TABLE IF NOT EXISTS imported(snapshot TEXT PRIMARY KEY,raw BLOB NOT NULL);
            CREATE TABLE IF NOT EXISTS roots(snapshot TEXT PRIMARY KEY,raw BLOB NOT NULL);
            CREATE TABLE IF NOT EXISTS pending(job TEXT,digest TEXT,PRIMARY KEY(job,digest));
        ''')
        self.db.commit()

    def close(self):
        self.db.close()

    def add_batch(self, receipt, *, local_nodes=None):
        if receipt['repository_id'] != self.repo.repository_id:
            raise OSError('batch belongs to another repository')
        snapshot = exact_id(receipt['snapshot'])
        cached = self.db.execute('SELECT raw FROM imported WHERE snapshot=?', (snapshot,)).fetchone()
        if cached:
            intent = strict_json_loads(cached[0])
        else:
            intent = document(self.repo.dump(snapshot, 'batch.json'))
        if sha(canonical_bytes(intent)) != receipt['intent_sha256'] or intent['repository_id'] != self.repo.repository_id:
            raise OSError('repository batch identity differs')
        if cached:
            return
        node_names = [name for name in intent['files'] if name.startswith('n_')]
        restored = None
        if node_names and local_nodes is None:
            restored, _ = self.repo.read_batch(snapshot)
        for name, item in intent['files'].items():
            self.db.execute('INSERT OR IGNORE INTO locations VALUES(?,?,?,?,?)',
                            (item['sha256'], snapshot, name, item['byte_count'], receipt['verified_epoch']))
            if name.startswith('n_'):
                raw = local_nodes[name] if local_nodes is not None else (restored / name).read_bytes()
                if sha(raw) != item['sha256'] or name != 'n_' + sha(raw):
                    raise OSError('namespace node identity differs')
                self.db.execute('INSERT OR IGNORE INTO nodes VALUES(?,?)', (sha(raw), raw))
        self.db.execute('INSERT OR IGNORE INTO imported VALUES(?,?)', (snapshot, canonical_bytes(intent)))
        self.db.commit()

    def load(self, snapshot):
        """Reconstruct metadata from an exact native root, never from latest."""
        snapshot = exact_id(snapshot)
        chain, seen, current = [], set(), snapshot
        while current is not None:
            if current in seen:
                raise OSError('checkpoint ancestor cycle')
            seen.add(current)
            cached = self.db.execute('SELECT raw FROM roots WHERE snapshot=?', (current,)).fetchone()
            raw = cached[0] if cached else self.repo.dump(current, 'checkpoint.json').read_bytes()
            root = strict_json_loads(raw)
            validate_generated_object_envelope(root['generated_object'])
            if root.get('contract_version') != 'LatticeRepositoryCheckpoint/1.0' or root.get('repository_id') != self.repo.repository_id:
                raise OSError('checkpoint repository/contract differs')
            chain.append((current, root, raw))
            current = root['parent']
        for native, root, raw in reversed(chain):
            if root['parent'] is not None:
                parent_raw = self.db.execute('SELECT raw FROM roots WHERE snapshot=?', (root['parent'],)).fetchone()[0]
                if sha(parent_raw) != root['parent_sha256']:
                    raise OSError('checkpoint parent binding differs')
            for receipt in root['batches']:
                self.add_batch(receipt)
            self.db.execute('INSERT OR IGNORE INTO roots VALUES(?,?)', (native, raw))
            self.db.commit()
        return chain[0][1]

    def node(self, digest):
        exact_id(digest)
        row = self.db.execute('SELECT raw FROM nodes WHERE digest=?', (digest,)).fetchone()
        if row is None or sha(row[0]) != digest:
            raise OSError('namespace node missing/corrupt')
        value = strict_json_loads(row[0])
        if canonical_bytes(value) != row[0]:
            raise OSError('noncanonical namespace node')
        return value

    def put_node(self, job, value):
        raw = canonical_bytes(value)
        digest = sha(raw)
        if self.db.execute('SELECT 1 FROM nodes WHERE digest=?', (digest,)).fetchone() is None:
            self.db.execute('INSERT INTO nodes VALUES(?,?)', (digest, raw))
            self.db.execute('INSERT INTO pending VALUES(?,?)', (job, digest))
        return digest

    def lookup(self, root, name):
        key, depth = path_key(name), 0
        while root:
            value = self.node(root)
            if 'leaf' in value:
                return value['leaf'] if value['leaf']['path'] == name else None
            root = value['children'].get(key[depth])
            depth += 1
        return None

    def replace(self, job, root, entry, depth=0):
        """Persistent radix-16 trie; only changed branches are emitted.

        SHA-256 distributes path keys; it does not supply encryption or custody.
        Leaf splitting bounds fanout and avoids history-sized directory nodes.
        """
        if root is None:
            return self.put_node(job, {'leaf': entry})
        value = self.node(root)
        key = path_key(entry['path'])
        if 'leaf' in value:
            old = value['leaf']
            if old['path'] == entry['path']:
                return root if old == entry else self.put_node(job, {'leaf': entry})
            if depth >= 64:
                raise OSError('path hash collision; refuse ambiguous namespace')
            children = {path_key(old['path'])[depth]: root}
        else:
            children = dict(value['children'])
        if depth >= 64:
            raise OSError('invalid namespace depth')
        branch = key[depth]
        children[branch] = self.replace(job, children.get(branch), entry, depth+1)
        return self.put_node(job, {'children': children})

    def entries(self, root):
        stack = [root] if root else []
        while stack:
            node = self.node(stack.pop())
            if 'leaf' in node:
                yield node['leaf']
            else:
                stack.extend(node['children'].values())

    def remove(self, job, root, name, depth=0):
        """Remove one checked leaf without changing surviving branch depths.

        A singleton internal node must stay at its original hash-key depth;
        reparenting it would change routing for lookup and later replacements.
        Prior nodes remain immutable and are still reachable by prior roots.
        """
        if root is None:
            raise OSError('namespace removal target missing')
        value = self.node(root)
        if 'leaf' in value:
            if value['leaf']['path'] != name:
                raise OSError('namespace removal target missing')
            return None
        if depth >= 64:
            raise OSError('invalid namespace depth')
        children = dict(value['children'])
        branch = path_key(name)[depth]
        child = self.remove(job, children.get(branch), name, depth+1)
        if child is None:
            del children[branch]
        else:
            children[branch] = child
        return self.put_node(job, {'children': children}) if children else None

    def selected(self):
        path = self.repo.control / 'selected.json'
        return document(path)['snapshot'] if path.exists() else None

    def publish(self, job, changes, *, deletions=(), baseline=None, expected=None, qualify=None):
        """Apply exact additions/replacements; previous roots retain all versions.

        `changes` yields (application path, source path, expected digest, length).
        It is spooled before dispatch. Same-size raw changes must be independently
        hashed by the caller; metadata/mtime never authorizes reuse. Absence is
        not deletion. `deletions` yields (path, hash of complete canonical baseline
        leaf); it requires an exact baseline and a complete membership oracle.
        Removal affects this namespace only, never stored objects or old roots.
        Lattice semantic qualification is a separate consumer seam.
        """
        if not job or not job.isalnum() or len(job) > 64:
            raise ValueError('alphanumeric checkpoint job identity required')
        with self.repo.locked():
            return self._publish(job, changes, deletions=deletions, baseline=baseline, expected=expected, qualify=qualify)

    def _publish(self, job, changes, *, deletions, baseline, expected, qualify):
        from .repository_verification import health, verify_namespace
        previous = self.load(exact_id(baseline)) if baseline is not None else None
        root = previous['namespace'] if previous else None
        home = self.repo.control / ('checkpoint-' + job)
        home.mkdir(mode=0o700, exist_ok=True)
        state = connect(home / 'state.sqlite3', self.catalog_bytes)
        try:
            started = time.monotonic()
            commands_before = self.repo.commands
            native_seconds_before = self.repo.command_seconds
            state.executescript('''CREATE TABLE IF NOT EXISTS changes(path TEXT PRIMARY KEY,source TEXT,digest TEXT,size INTEGER);
                CREATE TABLE IF NOT EXISTS deletions(path TEXT PRIMARY KEY,leaf_sha256 TEXT);
                CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,raw BLOB);
                CREATE TEMP TABLE incoming_changes(path TEXT PRIMARY KEY,source TEXT,digest TEXT,size INTEGER);
                CREATE TEMP TABLE incoming_deletions(path TEXT PRIMARY KEY,leaf_sha256 TEXT);
                CREATE TEMP TABLE incoming_expected(path TEXT PRIMARY KEY,digest TEXT,size INTEGER);''')
            state.execute('PRAGMA temp.max_page_count=' + str(max(1, self.catalog_bytes // 4096)))
            for name, source, digest, size in changes:
                self.repo.check()
                path_key(name)
                exact_id(digest)
                if type(size) is not int or size < 0:
                    raise ValueError('nonnegative exact byte length required')
                try:
                    state.execute('INSERT INTO incoming_changes VALUES(?,?,?,?)', (name, str(source), digest, size))
                except sqlite3.IntegrityError as error:
                    raise OSError('duplicate checkpoint change path') from error
            for name, leaf_digest in deletions:
                self.repo.check()
                path_key(name)
                exact_id(leaf_digest)
                try:
                    state.execute('INSERT INTO incoming_deletions VALUES(?,?)', (name, leaf_digest))
                except sqlite3.IntegrityError as error:
                    raise OSError('duplicate namespace removal path') from error
                leaf = self.lookup(root, name)
                if leaf is None or sha(canonical_bytes(leaf)) != leaf_digest:
                    raise OSError('namespace removal baseline leaf differs/missing')
            if state.execute('SELECT 1 FROM incoming_deletions LIMIT 1').fetchone():
                if previous is None or expected is None:
                    raise OSError('namespace removals require exact baseline and complete membership oracle')
            if state.execute('SELECT 1 FROM incoming_changes JOIN incoming_deletions USING(path) LIMIT 1').fetchone():
                raise OSError('namespace removal overlaps checkpoint change')
            if expected is not None:
                for name, (digest, size) in expected.items():
                    self.repo.check()
                    path_key(name)
                    exact_id(digest)
                    if type(size) is not int or size < 0:
                        raise ValueError('nonnegative exact oracle byte length required')
                    state.execute('INSERT INTO incoming_expected VALUES(?,?,?)', (name, digest, size))
                expected = _SpooledMembership(state)
            def stream_binding(table):
                h = hashlib.sha256()
                count = 0
                for row in state.execute('SELECT * FROM ' + table + ' ORDER BY path'):
                    self.repo.check()
                    raw = canonical_bytes(list(row))
                    h.update(len(raw).to_bytes(8, 'big'))
                    h.update(raw)
                    count += 1
                return {'sha256':h.hexdigest(), 'count':count}
            binding = {'contract_version':'LatticeRepositoryCheckpointRequest/2.0',
                       'repository_id': self.repo.repository_id, 'baseline': baseline,
                       'baseline_sha256':sha(canonical_bytes(previous)) if previous is not None else None,
                       'baseline_namespace':previous['namespace'] if previous is not None else None,
                       'changes':stream_binding('incoming_changes'), 'deletions':stream_binding('incoming_deletions'),
                       'expected':stream_binding('incoming_expected') if expected is not None else None,
                       'limits': vars(self.repo.limits), 'producer_sha256': identity(Path(__file__))[0]}
            request = home / 'request.json'
            if request.exists():
                if document(request)['binding'] != binding:
                    raise OSError('checkpoint resume binding differs')
            else:
                atomic(request, {'binding': binding, 'artifact_id': 'artifact:' + str(uuid.uuid4()), 'created_epoch': time.time(), 'generated_at':stamp()})
            # Only the exact, fully spooled request may populate durable work.
            # A failed/short input iterator cannot leave stale rows for a retry.
            state.execute('DELETE FROM changes')
            state.execute('INSERT INTO changes SELECT * FROM incoming_changes')
            state.execute('DELETE FROM deletions')
            state.execute('INSERT INTO deletions SELECT * FROM incoming_deletions')
            state.commit()
            selection = self.selected()
            if selection not in (baseline, None):
                done = home / 'result.json'
                if done.exists() and document(done)['snapshot'] == selection:
                    # A retained success does not authorize ignoring newer
                    # unresolved checks or known repository corruption.
                    health(self)
                    return document(done)
                raise OSError('selected checkpoint changed; refuse displacing another root')
            for name, _ in state.execute('SELECT * FROM deletions ORDER BY path'):
                root = self.remove(job, root, name)
            receipts = []
            metrics_before = dict(self.repo.metrics)
            batch, batch_bytes, sequence = {}, 0, 0
            def admit_batch():
                nonlocal batch, batch_bytes, sequence
                if not batch:
                    return
                receipt = self.repo.admit(job + '-objects-' + str(sequence), batch)
                self.add_batch(receipt)
                receipts.append(batch_reference(receipt))
                sequence += 1
                batch, batch_bytes = {}, 0
                atomic(home / 'status.json', {'phase': 'admitting', 'completed_batches': sequence, 'latest_snapshot': receipt['snapshot'], 'elapsed_seconds': time.time()-document(request)['created_epoch'], 'remaining_bytes': None})
            # Preserve independent path admissions even when content deduplicates.
            for name, source, digest, size in state.execute('SELECT * FROM changes ORDER BY path'):
                old = self.lookup(root, name)
                if old and old['sha256'] == digest and old['byte_count'] == size:
                    continue
                if size > self.repo.limits.large_file_bytes:
                    raise SnapshotResourceRefusal('single object exceeds explicit large-file bound')
                member = 'o_' + digest
                if member not in batch and (len(batch) >= self.repo.limits.batch_files or batch_bytes + size > self.repo.limits.batch_bytes):
                    admit_batch()
                if member not in batch:
                    batch[member] = (Path(source), digest, size)
                    batch_bytes += size
            admit_batch()
            for name, _, digest, size in state.execute('SELECT * FROM changes ORDER BY path'):
                old = self.lookup(root, name)
                if old and old['sha256'] == digest and old['byte_count'] == size:
                    continue
                location = self.db.execute("SELECT snapshot,member,verified FROM locations WHERE digest=? AND member=? ORDER BY verified DESC LIMIT 1", (digest, 'o_'+digest)).fetchone()
                entry = {'path': name, 'sha256': digest, 'byte_count': size, 'snapshot': location[0], 'member': location[1], 'verified_epoch': location[2]}
                root = self.replace(job, root, entry)
            self.db.commit()
            # Every pending node is bounded and admitted; unchanged nodes are not
            # exported again. Obsolete intermediate nodes are harmless retained
            # metadata, not a reason to prune another checkpoint's dependencies.
            pending = self.db.execute('SELECT nodes.digest,nodes.raw FROM pending JOIN nodes USING(digest) WHERE job=? ORDER BY digest', (job,))
            group, raw_nodes, count_bytes, sequence = {}, {}, 0, 0
            def nodes_batch():
                nonlocal group, raw_nodes, count_bytes, sequence
                if group:
                    receipt = self.repo.admit(job + '-nodes-' + str(sequence), group)
                    self.add_batch(receipt, local_nodes=raw_nodes)
                    receipts.append(batch_reference(receipt))
                    group, raw_nodes, count_bytes = {}, {}, 0
                    sequence += 1
            for digest, raw in pending:
                if group and (len(group) >= self.repo.limits.batch_files or count_bytes+len(raw) > self.repo.limits.batch_bytes):
                    nodes_batch()
                name = 'n_' + digest
                target = home / name
                stage_verified(target, (digest, len(raw)), lambda output: output.write(raw), check=self.repo.check)
                group[name] = (target, digest, len(raw))
                raw_nodes[name] = raw
                count_bytes += len(raw)
            nodes_batch()
            request_body = document(request)
            body = {'contract_version': 'LatticeRepositoryCheckpoint/1.0', 'repository_id': self.repo.repository_id,
                    'parent': baseline, 'parent_sha256': sha(canonical_bytes(previous)) if previous else None,
                    'namespace': root, 'batches': receipts, 'job': job,
                    'semantic_qualification': None,
                    'verification_basis': 'new logical bytes read back; inherited bytes retain prior verification epochs; latent corruption requires reads/scrubs'}
            body['generated_object'] = generated_object(kind='lattice-repository-checkpoint', schema_name='lattice-repository-checkpoint', role='snapshot',
                subject='restic:'+self.repo.repository_id, artifact_id=request_body['artifact_id'], generated_at=request_body['generated_at'], sources=[
                    {'ref':'repository:namespace','revision':root or 'empty','sha256':None},
                    {'ref':'repository:checkpoint-request','revision':None,'sha256':sha(canonical_bytes(request_body))}])
            # Independent traversal validates the result, not the producer's delta.
            conclusion = verify_namespace(self, body, expected=expected)
            # Health is rechecked above on every unfinished retry. Its changing
            # observations (for example metadata counts) remain read-side state,
            # outside immutable root and semantic qualification identity.
            body['repository_qualification'] = {**conclusion,
                'repository_integrity': {'state': conclusion['repository_integrity']['state']}}
            if qualify is not None:
                body['semantic_qualification'] = qualify(body)
            atomic(home / 'checkpoint.json', body)
            if self.repo.fault:
                self.repo.fault('before-root', job)
            root_bytes = (home / 'checkpoint.json').read_bytes()
            receipt = self.repo.admit(job + '-root', {'checkpoint.json': (home / 'checkpoint.json', sha(root_bytes), len(root_bytes))})
            result = {'snapshot': receipt['snapshot'], 'repository_id': self.repo.repository_id, 'checkpoint_sha256': sha(root_bytes), 'namespace': root,
                      'repository_verified': True, 'lattice_semantics_verified': body['semantic_qualification'] is not None,
                      'metrics': {key:self.repo.metrics[key]-metrics_before[key] for key in self.repo.metrics},
                      'native_commands': self.repo.commands-commands_before,
                      'native_seconds': self.repo.command_seconds-native_seconds_before,
                      'elapsed_seconds': time.monotonic()-started,
                      'new_namespace_nodes': self.db.execute('SELECT count(*) FROM pending WHERE job=?',(job,)).fetchone()[0]}
            self.db.execute('INSERT OR IGNORE INTO roots VALUES(?,?)', (receipt['snapshot'], root_bytes))
            self.db.commit()
            atomic(home / 'result.json', result)
            atomic(self.repo.control / 'selected.json', result)
            atomic(home / 'status.json', {'phase': 'complete', **result})
            return result
        except BaseException as error:
            atomic(home / 'failure.json', {'type':type(error).__name__, 'message':str(error), 'epoch':time.time()})
            atomic(home / 'status.json', {'phase':'failed','failure':{'type':type(error).__name__,'message':str(error)},
                                         'previous_selected':self.selected(),'completed_batches_retained':True})
            raise
        finally:
            state.close()

    def restore(self, snapshot, destination):
        """Exact raw namespace restore; Lattice detachment is a separate seam."""
        from .repository_verification import verify_namespace
        body = self.load(snapshot)
        integrity = verify_namespace(self, body, recovery=True)['repository_integrity']
        destination = Path(destination).absolute()
        if destination.exists() or destination.is_symlink():
            raise FileExistsError(destination)
        destination.mkdir(parents=True, mode=0o700)
        with closing(connect(self.repo.control / ('restore-'+uuid.uuid4().hex+'.sqlite3'), self.catalog_bytes)) as work:
            work.execute('CREATE TABLE files(path TEXT PRIMARY KEY,snapshot TEXT,member TEXT,digest TEXT,size INTEGER)')
            for entry in self.entries(body['namespace']):
                work.execute('INSERT INTO files VALUES(?,?,?,?,?)', (entry['path'],entry['snapshot'],entry['member'],entry['sha256'],entry['byte_count']))
            work.commit()
            for native, in work.execute('SELECT DISTINCT snapshot FROM files'):
                readback, _ = self.repo.read_batch(native)
                for name, member, digest, size in work.execute('SELECT path,member,digest,size FROM files WHERE snapshot=?', (native,)):
                    target = destination / name
                    target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                    shutil.copyfile(readback / member, target)
                    os.chmod(target, 0o600)
                    if identity(target) != (digest, size):
                        raise OSError('restored namespace content differs')
                    sync_checkpoint(destination, [target], {target.parent})
        sync_directory(destination)
        return {'snapshot':snapshot, 'namespace':body['namespace'], 'repository_integrity':integrity, 'restored':True, 'lattice_detachment_verified':False}
