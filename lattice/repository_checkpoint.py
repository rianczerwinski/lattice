"""Structurally shared repository namespaces and exact checkpoint recovery.

RepositoryCheckpoint/1 is deliberately distinct from LatticeBackup/5. It proves
namespace storage, not SQLite/ledger/admission semantics or detached startup.
The SQLite catalog is a rebuildable index of immutable native manifests.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
import hashlib
import fcntl
import ctypes
import errno
import os
from pathlib import Path
import shutil
import stat
import resource
import re
import sqlite3
import sys
import time
import uuid

from .canonical import canonical_bytes, generated_object, stamp, strict_json_loads, validate_generated_object_envelope
from .durability import sync_checkpoint, sync_directory
from .snapshot_index import checked_path, DEFAULT_LIMITS, SnapshotResourceRefusal, job_connect
from .snapshot_repository import atomic, document, exact_id, identity, sha, stage_verified, StagingBatch


def connect(path, limit):
    db = job_connect(path, spool=True)
    db.executescript('PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; PRAGMA fullfsync=ON; PRAGMA cache_size=-2048; PRAGMA temp_store=FILE; PRAGMA mmap_size=0;')
    db.execute('PRAGMA max_page_count=' + str(max(1, limit // 4096)))
    return db


@contextmanager
def materialization_lock(home):
    """Same destination fence across independently reconstructed catalogs.

    Uses the historical restore's flock boundary; this is an operator fence,
    not protection from a hostile process modifying the destination directly.
    """
    descriptor = os.open(home / 'restore.lock', os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(descriptor)


def publish_materialization(stage, destination):
    """Atomically publish without replacing even an empty destination.

    Darwin uses RENAME_EXCL (4); Linux renameat2 uses RENAME_NOREPLACE (1).
    https://man7.org/linux/man-pages/man2/rename.2.html
    An unavailable primitive refuses rather than weakening publication safety.
    """
    library = ctypes.CDLL(None, use_errno=True)
    if sys.platform == 'darwin':
        symbol = 'renamex_np'
        types = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint)
        arguments = (os.fsencode(stage), os.fsencode(destination), 4)
    elif sys.platform == 'linux':
        symbol = 'renameat2'
        types = (ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint)
        # Linux AT_FDCWD is -100; absolute paths ignore the corresponding fd.
        arguments = (-100, os.fsencode(stage), -100, os.fsencode(destination), 1)
    else:
        raise OSError(errno.ENOTSUP, 'exclusive materialization publication is unsupported on this platform')
    try:
        rename = getattr(library, symbol)
    except AttributeError as error:
        raise OSError(errno.ENOTSUP, f'exclusive materialization publication requires {symbol}') from error
    rename.argtypes = types
    rename.restype = ctypes.c_int
    if rename(*arguments) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), destination)


def path_key(name):
    checked_path(name, DEFAULT_LIMITS)
    return hashlib.sha256(name.encode()).hexdigest()


def materialization_producer_binding():
    """Bind source inputs or actual installed bytes, never source-file stand-ins.

    Source operations retain their checkout/lockfile identity. Wheels have no
    checkout neighbors: use the installer's cache-free application inventory
    and rehash installed distribution files instead of trusting RECORD hashes
    or version strings. Bind the whole environment, like runtime.json's frozen
    package set, so transitive dependencies and optional extras cannot escape
    the resume fence. An installed environment must be non-editable and have
    complete distribution inventories; no identity is cached across restores.
    """
    from importlib import metadata
    from .runtime_attestation import tree_inventory

    package = Path(__file__).resolve().parent
    root = package.parent
    manifests = [root/'pyproject.toml', root/'uv.lock']
    if any(path.exists() for path in manifests):
        # A partial source input set must refuse, not become an installed bind.
        return {str(path.relative_to(root)):identity(path)[0] for path in
                sorted(package.rglob('*.py')) + manifests}
    application = metadata.distribution('lattice')
    if Path(application.locate_file('lattice')).resolve() != package:
        raise OSError('materializer distribution does not own imported package')
    binding = {'installed/lattice/'+str(item['path']):item['sha256']
               for item in tree_inventory(package)}
    binding['installed/python'] = sha(canonical_bytes({
        'version':sys.version, 'implementation':sys.implementation.name,
        'executable_sha256':identity(Path(sys.executable).resolve())[0],
        'sqlite_version':sqlite3.sqlite_version}))
    seen = set()
    for distribution in metadata.distributions():
        name = distribution.metadata['Name']
        if not name or not distribution.version:
            raise OSError('materializer dependency identity missing')
        name = re.sub(r'[-_.]+', '-', name).lower()
        if name in seen:
            raise OSError('ambiguous materializer dependency: '+name)
        seen.add(name)
        direct = distribution.read_text('direct_url.json')
        if direct and strict_json_loads(direct).get('dir_info',{}).get('editable'):
            raise OSError('editable materializer dependency: '+name)
        files = distribution.files
        if not files:
            raise OSError('materializer dependency inventory missing: '+name)
        inventory = []
        for path in sorted(files):
            if '__pycache__' in path.parts or path.suffix == '.pyc':
                continue
            digest, size = identity(distribution.locate_file(path))
            inventory.append({'path':str(path),'sha256':digest,'byte_count':size})
        if not inventory:
            raise OSError('materializer dependency inventory empty: '+name)
        binding['installed/distribution/'+name] = sha(canonical_bytes({
            'name':name,'version':distribution.version,'files':inventory}))
    return binding


def batch_reference(receipt):
    return {key: receipt[key] for key in ('repository_id','snapshot','intent_sha256','verified_epoch','basis')}


class _SpooledMembership:
    """The complete external oracle as bound before native dispatch."""
    def __init__(self, db):
        self.db = db

    def items(self):
        return ((name, (digest, size)) for name, digest, size in
                self.db.execute('SELECT * FROM incoming_expected ORDER BY path'))


def adopt_checkpoint_request(repo, job, request, binding, adoption):
    """Explicit producer transition; every semantic request field stays exact.

    This records execution provenance, never fresh payload verification. Native
    tag/manifest/receipt/catalog reconciliation still runs for every admission.
    The caller must bind and verify the actual execution policy/code document
    named by execution_binding_sha256 before entering the repository operation.
    """
    fields = {'contract_version', 'job', 'predecessor_request_sha256',
              'predecessor_producer_sha256', 'successor_producer_sha256',
              'execution_binding_sha256', 'completed_receipts'}
    if (set(adoption) != fields or adoption['contract_version'] != 'LatticeCheckpointAdoption/1.0'
            or adoption['job'] != job or request.is_symlink()):
        raise OSError('invalid explicit checkpoint adoption')
    for key in fields - {'contract_version', 'job', 'completed_receipts'}:
        exact_id(adoption[key])
    old = document(request)
    previous = old['binding']
    if (sha(request.read_bytes()) != adoption['predecessor_request_sha256']
            or previous['producer_sha256'] != adoption['predecessor_producer_sha256']
            or binding['producer_sha256'] != adoption['successor_producer_sha256']
            or previous['producer_sha256'] == binding['producer_sha256']
            or {k:v for k,v in previous.items() if k != 'producer_sha256'} !=
               {k:v for k,v in binding.items() if k != 'producer_sha256'}):
        raise OSError('checkpoint predecessor semantic/producer binding differs')
    receipts = adoption['completed_receipts']
    if (not isinstance(receipts, dict) or not receipts
            or set(receipts) != {job+'-objects-'+str(i) for i in range(len(receipts))}):
        raise OSError('checkpoint adoption requires exact completed object prefix')
    for unit, expected in receipts.items():
        repo.check()
        exact_id(expected)
        receipt = repo.control / ('batch-'+unit) / 'receipt.json'
        if receipt.is_symlink() or sha(receipt.read_bytes()) != expected:
            raise OSError('checkpoint predecessor receipt differs: '+unit)
    record = {**adoption, 'predecessor_binding':previous, 'successor_binding':binding}
    path = request.with_name('continuation.json')
    if path.exists():
        if document(path) != record:
            raise OSError('checkpoint continuation execution binding differs')
    else:
        if any(request.with_name(name).exists() for name in ('checkpoint.json','result.json')):
            raise OSError('cannot adopt an already qualified checkpoint')
        atomic(path, record)
    return {'contract_version':'LatticeCheckpointContinuation/1.0',
            'request_sha256':sha(canonical_bytes(record)),
            'predecessor_request_sha256':adoption['predecessor_request_sha256'],
            'execution_binding_sha256':adoption['execution_binding_sha256'],
            'successor_producer_sha256':adoption['successor_producer_sha256']}


class Checkpoints:
    def __init__(self, repository, *, catalog_bytes=None, scrub_metadata_records=4096, predecessor_adoption=None):
        self.repo = repository
        self.predecessor_adoption = predecessor_adoption
        ceiling = repository.limits.catalog_bytes
        catalog_bytes = ceiling if catalog_bytes is None else catalog_bytes
        if type(catalog_bytes) is not int or not 4096 <= catalog_bytes <= ceiling:
            raise ValueError('catalog byte bound must fit selected repository ceiling')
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

    def add_batch(self, receipt, *, local_nodes=None, manifest=None):
        if receipt['repository_id'] != self.repo.repository_id:
            raise OSError('batch belongs to another repository')
        snapshot = exact_id(receipt['snapshot'])
        cached = self.db.execute('SELECT raw FROM imported WHERE snapshot=?', (snapshot,)).fetchone()
        if manifest is not None:
            intent = manifest.for_snapshot(snapshot)
        elif cached:
            intent = strict_json_loads(cached[0])
        else:
            from .snapshot_repository import BatchManifest
            manifest = BatchManifest(snapshot, self.repo.dump(snapshot, 'batch.json').read_bytes())
            intent = manifest.for_snapshot(snapshot)
        if sha(canonical_bytes(intent)) != receipt['intent_sha256'] or intent['repository_id'] != self.repo.repository_id:
            raise OSError('repository batch identity differs')
        if cached:
            if cached[0] != canonical_bytes(intent):
                raise OSError('cached repository batch differs')
            return
        node_names = [name for name in intent['files'] if name.startswith('n_')]
        restored = None
        if node_names and local_nodes is None:
            restored, _ = self.repo.read_batch(snapshot, manifest=manifest)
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

    def merge_edits(self, job, root, edits):
        """Merge hash-ordered disk-spooled edits into the persistent radix trie.

        Two lookahead rows and at most 64 radix frames are live in Python.
        Each changed branch is written only after its final children are known;
        no intermediate root enters the catalog or native admission stream.
        Untouched subtrees, including their verification epochs, stay shared.
        Edits are (path hash, canonical leaf bytes or None for exact removal).
        The caller validates removals and collision-free paths before dispatch.
        """
        edits = iter(edits)
        first, second = next(edits, None), next(edits, None)

        def consume():
            nonlocal first, second
            current = first
            first, second = second, next(edits, None)
            return current

        def merge(current, prefix):
            self.repo.check()
            if first is None or not first[0].startswith(prefix):
                return current
            value = self.node(current) if current else None
            leaf = value['leaf'] if value is not None and 'leaf' in value else None
            old_key = path_key(leaf['path']) if leaf is not None else None
            single = second is None or not second[0].startswith(prefix)
            if single and (current is None or old_key == first[0]):
                key, raw = consume()
                if raw is None:
                    if leaf is None:
                        raise OSError('namespace removal target missing')
                    return self.remove(job, current, leaf['path'], len(prefix))
                entry = strict_json_loads(raw)
                if leaf is not None and leaf['path'] != entry['path']:
                    raise OSError('path hash collision; refuse ambiguous namespace')
                return self.put_node(job, {'leaf': entry})
            if len(prefix) >= 64:
                raise OSError('path hash collision; refuse ambiguous namespace')
            children = {}
            for branch in '0123456789abcdef':
                previous = (current if old_key[len(prefix)] == branch else None) if leaf is not None else (
                    value['children'].get(branch) if value is not None else None)
                child = merge(previous, prefix + branch)
                if child is not None:
                    children[branch] = child
            if not children:
                return None
            # A formerly absent/leaf subtree need not gain a redundant branch
            # after a removal. Existing internal depths must remain unchanged.
            if (value is None or leaf is not None) and len(children) == 1:
                child = next(iter(children.values()))
                if 'leaf' in self.node(child):
                    return child
            return self.put_node(job, {'children': children})

        return merge(root, '')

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

    def compact(self, job, source, *, expected, qualify=None, operation_lease=None):
        """Admit an unselected parent-free equivalent of the selected root.

        Full external membership is mandatory. Generic namespaces gain storage
        proof only; RepositoryBackups supplies fresh Backup/5 qualification.
        Existing source, selection and committed worker receipts stay intact.
        """
        if not job or not job.isalnum() or len(job) > 64:
            raise ValueError('alphanumeric checkpoint job identity required')
        if expected is None:
            raise ValueError('compaction requires complete independent membership')
        source = exact_id(source)
        with self.repo.operation(operation_lease), self.repo.locked():
            if self.selected() != source:
                raise OSError('compaction source is not the selected checkpoint')
            return self._publish(job, (), deletions=(), baseline=source,
                expected=expected, qualify=qualify, parent_free=True)

    def _parent_free_cover(self, previous, state):
        """Select covered node providers and exact leaves from native ancestry.

        Restrict provider choice to this source's authenticated receipt cover;
        unrelated rows in a warm catalog cannot introduce new dependencies.
        Native intents bind catalog locations and their original epochs. Whole
        required batches remain indivisible, including their unused members.
        """
        from .repository_verification import verify_namespace
        state.executescript('CREATE TEMP TABLE cover(snapshot TEXT PRIMARY KEY,raw BLOB);'
                            'CREATE TEMP TABLE ancestors(snapshot TEXT PRIMARY KEY);'
                            'CREATE TEMP TABLE needed(snapshot TEXT PRIMARY KEY);')
        current, body = previous['parent'], previous
        while True:
            self.repo.check()
            for receipt in body['batches']:
                native = exact_id(receipt['snapshot'])
                raw = canonical_bytes(batch_reference(receipt))
                prior = state.execute('SELECT raw FROM cover WHERE snapshot=?', (native,)).fetchone()
                if prior is not None and prior[0] != raw:
                    raise OSError('compaction receipt identity/epoch conflicts')
                state.execute('INSERT OR IGNORE INTO cover VALUES(?,?)', (native, raw))
            if current is None:
                break
            state.execute('INSERT INTO ancestors VALUES(?)', (current,))
            body = self.load(current)
            current = body['parent']
        # The immediate source and every ancestor are compared to native bytes,
        # including the singleton root batch's independent admission binding.
        for native, in state.execute('SELECT snapshot FROM ancestors ORDER BY snapshot'):
            cached = self.load(native)
            self._check_native_compaction_root(native, cached)
        for native, raw in state.execute('SELECT * FROM cover ORDER BY snapshot'):
            receipt = strict_json_loads(raw)
            epoch = receipt['verified_epoch']
            if type(epoch) not in (int, float) or not 0 < epoch < float('inf'):
                raise OSError('compaction original verification epoch invalid')
            intent_raw = self.repo.dump(native, 'batch.json').read_bytes()
            intent = strict_json_loads(intent_raw)
            if (canonical_bytes(intent) != intent_raw or sha(intent_raw) != receipt['intent_sha256']
                    or receipt['repository_id'] != self.repo.repository_id
                    or intent.get('contract_version') != 'LatticeRepositoryBatch/1.0'
                    or intent.get('repository_id') != self.repo.repository_id or intent.get('purpose') != 'data'):
                raise OSError('compaction native batch binding differs')
            if self.db.execute('SELECT count(*) FROM locations WHERE snapshot=?', (native,)).fetchone()[0] != len(intent['files']):
                raise OSError('compaction native/catalog membership differs')
            for member, item in intent['files'].items():
                if self.db.execute('SELECT digest,size,verified FROM locations WHERE snapshot=? AND member=?',
                        (native, member)).fetchone() != (item['sha256'], item['byte_count'], epoch):
                    raise OSError('compaction native/catalog member epoch differs')
        verify_namespace(self, previous)
        stack = [previous['namespace']] if previous['namespace'] is not None else []
        while stack:
            self.repo.check()
            digest = stack.pop()
            provider = next((native for native, in self.db.execute(
                'SELECT snapshot FROM locations WHERE digest=? AND member=? ORDER BY snapshot', (digest, 'n_'+digest))
                if state.execute('SELECT 1 FROM cover WHERE snapshot=?', (native,)).fetchone()), None)
            if provider is None:
                raise OSError('compaction covered node provider missing')
            state.execute('INSERT OR IGNORE INTO needed VALUES(?)', (provider,))
            value = self.node(digest)
            if 'leaf' in value:
                state.execute('INSERT OR IGNORE INTO needed VALUES(?)', (value['leaf']['snapshot'],))
            else:
                stack.extend(value['children'].values())
        return [strict_json_loads(raw) for raw, in state.execute(
            'SELECT cover.raw FROM cover JOIN needed USING(snapshot) ORDER BY snapshot')]

    def _check_native_compaction_root(self, snapshot, body):
        raw = self.repo.dump(snapshot, 'checkpoint.json').read_bytes()
        intent = document(self.repo.dump(snapshot, 'batch.json'))
        if (raw != canonical_bytes(body) or intent.get('contract_version') != 'LatticeRepositoryBatch/1.0'
                or intent.get('repository_id') != self.repo.repository_id or intent.get('purpose') != 'data'
                or intent.get('files') != {'checkpoint.json': {'sha256':sha(raw), 'byte_count':len(raw)}}):
            raise OSError('compaction source native root binding differs')

    def publish(self, job, changes, *, deletions=(), baseline=None, expected=None, qualify=None, operation_lease=None):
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
        with self.repo.operation(operation_lease), self.repo.locked():
            return self._publish(job, changes, deletions=deletions, baseline=baseline, expected=expected, qualify=qualify)

    def _publish(self, job, changes, *, deletions, baseline, expected, qualify, parent_free=False):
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
            if parent_free:
                binding['mode'] = 'parent-free-unselected-v1'
            request = home / 'request.json'
            continuation = None
            if self.predecessor_adoption is not None:
                if not request.exists():
                    raise OSError('checkpoint adoption requires retained request')
                continuation = adopt_checkpoint_request(self.repo, job, request, binding, self.predecessor_adoption)
            elif request.exists():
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
            state.execute('CREATE TEMP TABLE edits(key TEXT PRIMARY KEY,raw BLOB)')
            for name, _ in state.execute('SELECT * FROM deletions ORDER BY path'):
                state.execute('INSERT INTO edits VALUES(?,NULL)', (path_key(name),))
            receipts = []
            if parent_free:
                self._check_native_compaction_root(baseline, previous)
                receipts = self._parent_free_cover(previous, state)
                source_path = home / 'source-checkpoint.json'
                if source_path.exists() and document(source_path) != previous:
                    raise OSError('compaction retained source differs')
                if not source_path.exists():
                    atomic(source_path, previous)
            metrics_before = dict(self.repo.metrics)
            batch, batch_bytes, sequence = {}, 0, 0
            def admit_batch():
                nonlocal batch, batch_bytes, sequence
                if not batch:
                    return
                receipt = self.repo.admit(job + '-objects-' + str(sequence), batch, operation_lease=self.repo._operation,
                    on_verified=lambda receipt, manifest: self.add_batch(receipt, manifest=manifest))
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
                try:
                    state.execute('INSERT INTO edits VALUES(?,?)', (path_key(name), canonical_bytes(entry)))
                except sqlite3.IntegrityError as error:
                    raise OSError('path hash collision; refuse ambiguous namespace') from error
            root = self.merge_edits(job, root, state.execute('SELECT key,raw FROM edits ORDER BY key'))
            self.db.commit()
            # Only final changed nodes were built; unchanged nodes stay shared.
            # Exact retry rebuilds the same graph and native batch intents.
            pending = self.db.execute('SELECT nodes.digest,nodes.raw FROM pending JOIN nodes USING(digest) WHERE job=? ORDER BY digest', (job,))
            group, raw_nodes, count_bytes, sequence = {}, {}, 0, 0
            def nodes_batch():
                nonlocal group, raw_nodes, count_bytes, sequence
                if group:
                    receipt = self.repo.admit(job + '-nodes-' + str(sequence), group,
                        operation_lease=self.repo._operation, node_sources=raw_nodes,
                        on_verified=lambda receipt, manifest: self.add_batch(receipt, local_nodes=raw_nodes, manifest=manifest))
                    receipts.append(batch_reference(receipt))
                    group, raw_nodes, count_bytes = {}, {}, 0
                    sequence += 1
            for digest, raw in pending:
                self.repo.check()
                if group and (len(group) >= self.repo.limits.batch_files or count_bytes+len(raw) > self.repo.limits.batch_bytes):
                    nodes_batch()
                name = 'n_' + digest
                # The admission layer reconciles native intent/receipt/catalog
                # before materializing any source for this exact group.
                target = self.repo.control / ('batch-' + job + '-nodes-' + str(sequence)) / 'node-sources' / name
                group[name] = (target, digest, len(raw))
                raw_nodes[name] = raw
                count_bytes += len(raw)
            nodes_batch()
            request_body = document(request)
            body = {'contract_version': 'LatticeRepositoryCheckpoint/1.0', 'repository_id': self.repo.repository_id,
                    'parent': None if parent_free else baseline, 'parent_sha256': sha(canonical_bytes(previous)) if previous and not parent_free else None,
                    'namespace': root, 'batches': receipts, 'job': job,
                    'semantic_qualification': None,
                    'verification_basis': 'new logical bytes read back; inherited bytes retain prior verification epochs; latent corruption requires reads/scrubs'}
            if parent_free:
                # Provenance is not a loader dependency or retirement authority.
                body['compaction'] = {'source_snapshot':baseline, 'source_checkpoint_sha256':binding['baseline_sha256'],
                    'selection_updated':False, 'retirement_authorized':False}
            body['generated_object'] = generated_object(kind='lattice-repository-checkpoint', schema_name='lattice-repository-checkpoint', role='snapshot',
                subject='restic:'+self.repo.repository_id, artifact_id=request_body['artifact_id'], generated_at=request_body['generated_at'], sources=[
                    {'ref':'repository:namespace','revision':root or 'empty','sha256':None},
                    {'ref':'repository:checkpoint-request','revision':None,'sha256':sha(canonical_bytes(request_body))}])
            if continuation is not None:
                body['continuation'] = continuation
                body['generated_object']['sources'].append({
                    'ref':'repository:checkpoint-continuation', 'revision':None,
                    'sha256':continuation['request_sha256']})
            # Independent traversal validates the result, not the producer's delta.
            conclusion = verify_namespace(self, body, expected=expected)
            # Health is rechecked above on every unfinished retry. Its changing
            # observations (for example metadata counts) remain read-side state,
            # outside immutable root and semantic qualification identity.
            body['repository_qualification'] = {**conclusion,
                'repository_integrity': {'state': conclusion['repository_integrity']['state']}}
            if qualify is not None:
                unsigned_digest = sha(canonical_bytes(body))
                body['semantic_qualification'] = qualify(body)
                if parent_free and (not isinstance(body['semantic_qualification'], dict)
                        or body['semantic_qualification'].get('contract_version') != 'LatticeRepositorySemantics/1.0'
                        or body['semantic_qualification'].get('validation_binding',{}).get('checkpoint_sha256') != unsigned_digest
                        or sha(canonical_bytes({**body,'semantic_qualification':None})) != unsigned_digest):
                    raise OSError('compaction semantic qualification checkpoint binding differs')
            atomic(home / 'checkpoint.json', body)
            if self.repo.fault:
                self.repo.fault('before-root', job)
            root_bytes = (home / 'checkpoint.json').read_bytes()
            receipt = self.repo.admit(job + '-root', {'checkpoint.json': (home / 'checkpoint.json', sha(root_bytes), len(root_bytes))}, operation_lease=self.repo._operation)
            result = {'snapshot': receipt['snapshot'], 'repository_id': self.repo.repository_id, 'checkpoint_sha256': sha(root_bytes), 'namespace': root,
                      'repository_verified': True, 'lattice_semantics_verified': body['semantic_qualification'] is not None,
                      'metrics': {key:self.repo.metrics[key]-metrics_before[key] for key in self.repo.metrics},
                      'native_commands': self.repo.commands-commands_before,
                      'native_seconds': self.repo.command_seconds-native_seconds_before,
                      'elapsed_seconds': time.monotonic()-started,
                      'new_namespace_nodes': self.db.execute('SELECT count(*) FROM pending WHERE job=?',(job,)).fetchone()[0]}
            self.db.execute('INSERT OR IGNORE INTO roots VALUES(?,?)', (receipt['snapshot'], root_bytes))
            self.db.commit()
            if parent_free:
                result.update(selection_updated=False, retirement_authorized=False, source_snapshot=baseline)
            atomic(home / 'result.json', result)
            if not parent_free:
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

    def restore(self, snapshot, destination, *, resume=None, file_modes=None,
                directories=(), configuration=None, qualify=None):
        """Resume file-sized, independently verified raw materialization.

        The sibling operation home survives loss of the rebuildable catalog.
        A file is admitted only after byte verification and a durability barrier.
        Retry hashes admitted output locally; it never reads that payload again
        from native storage. At most one active file (large_file_bytes) plus its
        native dump can be repeated. Native metadata reconstruction and final
        verification can repeat; no wall-clock I/O bound is claimed.

        Native namespaces specify 0600 files/0700 parents. Backup/5 supplies its
        independently bound file modes and retained directories at this seam.
        Caller retains the destination/source-volume hold; the repository lock
        serializes operators sharing this control, not hostile filesystem writers.
        """
        from .repository_verification import verify_namespace
        from .durability import sync_tree_directories
        snapshot = exact_id(snapshot)
        destination = Path(os.path.abspath(destination))
        if destination.resolve() != destination:
            raise OSError('redirected restore destination')
        home = destination.with_name('.' + destination.name + '.repository-restore')
        if resume is not None and Path(os.path.abspath(resume)) != home:
            raise OSError('restore resume home differs')
        if home.is_symlink():
            raise OSError('redirected restore operation')
        home.mkdir(parents=True, mode=0o700, exist_ok=True)
        with materialization_lock(home), self.repo.locked(), closing(connect(home / 'state.sqlite3', self.catalog_bytes)) as work:
            started = time.monotonic()
            work.execute('PRAGMA temp.max_page_count=' + str(max(1,self.catalog_bytes // 4096)))
            work.executescript('CREATE TABLE IF NOT EXISTS completed(path TEXT PRIMARY KEY,raw BLOB);'
                              'CREATE TEMP TABLE files(path TEXT PRIMARY KEY,snapshot TEXT,member TEXT,digest TEXT,size INTEGER,mode INTEGER);'
                              'CREATE TEMP TABLE dirs(path TEXT PRIMARY KEY);')
            active = None
            def status(phase, **fields):
                count, size = work.execute('SELECT count(*),coalesce(sum(size),0) FROM files').fetchone()
                complete = work.execute('SELECT count(*) FROM completed').fetchone()[0]
                atomic(home / 'status.json', {
                    'phase':phase, 'snapshot':snapshot, 'destination':str(destination),
                    'operation':str(home), 'complete_units':complete, 'total_units':count if count >= complete else None,
                    'remaining_units':max(0,count-complete) if count >= complete else None, 'active_unit':active,
                    'failed_units':1 if phase == 'failed' and active is not None else 0,
                    'completed_basis':'retained durable receipts; resumed output is independently revalidated',
                    'results':'state.sqlite3:completed (exact file identities)',
                    'elapsed_seconds_this_process':time.monotonic()-started,
                    'logical_bytes':size, 'max_active_loss_bytes':self.repo.limits.large_file_bytes,
                    'eta_seconds':None, 'eta_basis':'unqualified; native I/O and final validation may repeat',
                    'cpu_seconds':time.process_time(),
                    'peak_rss_platform_units':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    'free_disk_bytes':shutil.disk_usage(home).free, **fields})
            try:
                status('validating')
                body = self.load(snapshot)
                # The catalog is an index, never independent root authority.
                if document(self.repo.dump(snapshot, 'checkpoint.json')) != body:
                    raise OSError('restore native root differs from catalog')
                integrity = verify_namespace(self, body, recovery=True)['repository_integrity']
                for entry in self.entries(body['namespace']):
                    mode = 0o600 if file_modes is None else file_modes.get(entry['path'], 0o600)
                    if type(mode) is not int or not 0 <= mode <= 0o7777:
                        raise OSError('invalid restore file mode')
                    if entry['byte_count'] > self.repo.limits.large_file_bytes:
                        raise SnapshotResourceRefusal('restore file exceeds configured bound')
                    work.execute('INSERT INTO files VALUES(?,?,?,?,?,?)',
                        (entry['path'],entry['snapshot'],entry['member'],entry['sha256'],entry['byte_count'],mode))
                    parts = entry['path'].split('/')
                    work.executemany('INSERT OR IGNORE INTO dirs VALUES(?)',
                                     (('/'.join(parts[:i]),) for i in range(1,len(parts))))
                for name in directories:
                    path_key(name)
                    parts = name.split('/')
                    work.executemany('INSERT OR IGNORE INTO dirs VALUES(?)',
                                     (('/'.join(parts[:i]),) for i in range(1,len(parts)+1)))
                if work.execute('SELECT 1 FROM files JOIN dirs USING(path)').fetchone():
                    raise OSError('restore layout file/directory conflict')
                h = hashlib.sha256()
                for table in ('files','dirs'):
                    for row in work.execute('SELECT * FROM ' + table + ' ORDER BY path'):
                        raw = canonical_bytes(list(row))
                        h.update(len(raw).to_bytes(8,'big') + raw)
                binding = {'contract_version':'LatticeRepositoryMaterialization/1.0',
                    'snapshot':snapshot, 'checkpoint_sha256':sha(canonical_bytes(body)),
                    'repository_id':self.repo.repository_id, 'repository':str(self.repo.path),
                    'destination':str(destination), 'operation':str(home),
                    'layout_sha256':h.hexdigest(), 'configuration':configuration,
                    'limits':vars(self.repo.limits), 'catalog_bytes':self.catalog_bytes,
                    'scrub_metadata_records':self.scrub_metadata_records,
                    'producer_sha256':materialization_producer_binding(),
                    'recovery_kit':self.repo.settings}
                request = home / 'request.json'
                stage = home / 'payload'
                if request.exists():
                    retained = document(request)
                    if retained['binding'] != binding:
                        raise OSError('restore resume binding differs')
                else:
                    if destination.exists() or destination.is_symlink() or stage.exists() or stage.is_symlink():
                        raise FileExistsError(destination)
                    # Reserve the exact initialization before creating payload.
                    # A retry may finish only an empty, private stage under this
                    # intent; no file can be copied before its inode is bound.
                    retained = {'binding':binding, 'payload_identity':None,
                                'artifact_id':'artifact:'+str(uuid.uuid4()), 'generated_at':stamp()}
                    atomic(request, retained)
                if retained['payload_identity'] is None:
                    if (destination.exists() or destination.is_symlink() or stage.is_symlink()
                            or work.execute('SELECT 1 FROM completed LIMIT 1').fetchone()):
                        raise OSError('restore initialization ownership differs')
                    stage.mkdir(mode=0o700,exist_ok=True)
                    if stat.S_IMODE(stage.stat().st_mode) != 0o700 or any(stage.iterdir()):
                        raise OSError('restore initialization payload differs')
                    sync_directory(home)
                    retained['payload_identity'] = [stage.stat().st_dev,stage.stat().st_ino]
                    atomic(request, retained)
                published = destination.exists() or destination.is_symlink()
                root = destination if published else stage
                if root.is_symlink() or not root.is_dir() or [root.stat().st_dev,root.stat().st_ino] != retained['payload_identity']:
                    raise OSError('restore publication ownership differs')
                if stat.S_IMODE(root.stat().st_mode) != 0o700:
                    raise OSError('restore root mode differs')
                if published and stage.exists():
                    raise FileExistsError(destination)
                def checked_file(path, expected, mode):
                    if identity(path,self.repo.check) != expected or stat.S_IMODE(path.stat().st_mode) != mode:
                        raise OSError('restored completed output differs')
                for name, in work.execute('SELECT path FROM dirs ORDER BY length(path),path'):
                    target = root/name
                    if target.is_symlink():
                        raise OSError('redirected restore directory')
                    if published and not target.is_dir():
                        raise OSError('published restore directory missing')
                    target.mkdir(mode=0o700,exist_ok=True)
                    if stat.S_IMODE(target.stat().st_mode) != 0o700:
                        raise OSError('restore directory mode differs')
                # Completed rows are receipts, not authority: resolve each against
                # the fresh namespace plan and re-read every admitted byte.
                for name, raw in work.execute('SELECT * FROM completed ORDER BY path'):
                    active = {'path':name, 'operation':'revalidating-completed-output'}
                    status('revalidating')
                    row = work.execute('SELECT * FROM files WHERE path=?',(name,)).fetchone()
                    if row is None or canonical_bytes(list(row)) != raw:
                        raise OSError('restore completed unit binding differs')
                    checked_file(root/name,(row[3],row[4]),row[5])
                active = None
                for row in work.execute('SELECT * FROM files ORDER BY path'):
                    self.repo.check()
                    name,native,member,digest,size,mode = row
                    if work.execute('SELECT 1 FROM completed WHERE path=?',(name,)).fetchone():
                        continue
                    if published:
                        raise OSError('published restore has incomplete unit receipts')
                    active = {'path':name,'sha256':digest,'byte_count':size,'mode':mode,
                              'snapshot':native,'member':member}
                    status('materializing')
                    target = root/name
                    if target.exists() or target.is_symlink():
                        # A crash between durable output and receipt can reconcile
                        # exact bytes; changed evidence is retained and refused.
                        checked_file(target,(digest,size),mode)
                    else:
                        candidate = home / ('file-'+uuid.uuid4().hex)
                        source = self.repo.dump(native,member,max_bytes=max(1,size))
                        def copy(output):
                            with source.open('rb') as incoming:
                                while chunk := incoming.read(1024*1024):
                                    self.repo.check()
                                    output.write(chunk)
                        stage_verified(candidate,(digest,size),copy,check=self.repo.check)
                        os.chmod(candidate,mode)
                        sync_checkpoint(home,[candidate],{home})
                        os.rename(candidate,target)
                    parents = {root,home}
                    parent = target.parent
                    while parent != root:
                        parents.add(parent)
                        parent = parent.parent
                    sync_checkpoint(root,[target],parents)
                    work.execute('INSERT INTO completed VALUES(?,?)',(name,canonical_bytes(list(row))))
                    work.commit()
                    active = None
                    status('materializing',latest_completed=name)
                    if self.repo.fault:
                        self.repo.fault('restore-unit',name)
                # Enumerate output independently; no extra file, redirected entry,
                # or directory can hide behind the completion receipts.
                work.executescript('CREATE TEMP TABLE actual_files(path TEXT PRIMARY KEY); CREATE TEMP TABLE actual_dirs(path TEXT PRIMARY KEY);')
                # Disk queue follows SnapshotIndex.walk's bounded traversal;
                # no directory-sized Python list is retained.
                work.execute('CREATE TEMP TABLE queue(id INTEGER PRIMARY KEY,path TEXT)')
                work.execute("INSERT INTO queue(path) VALUES('')")
                while queued := work.execute('SELECT id,path FROM queue ORDER BY id LIMIT 1').fetchone():
                    queue_id,parent = queued
                    with os.scandir(root/parent) as children:
                        for child in children:
                            self.repo.check()
                            relative = (Path(parent)/child.name).as_posix()
                            mode = child.stat(follow_symlinks=False).st_mode
                            if stat.S_ISDIR(mode):
                                kind = 'actual_dirs'
                                work.execute('INSERT INTO queue(path) VALUES(?)',(relative,))
                            elif stat.S_ISREG(mode):
                                kind = 'actual_files'
                            else:
                                raise OSError('redirected or unsupported restore output')
                            work.execute('INSERT INTO '+kind+' VALUES(?)',(relative,))
                    work.execute('DELETE FROM queue WHERE id=?',(queue_id,))
                for expected,actual in (('files','actual_files'),('dirs','actual_dirs')):
                    if work.execute('SELECT path FROM '+expected+' EXCEPT SELECT path FROM '+actual).fetchone() or work.execute('SELECT path FROM '+actual+' EXCEPT SELECT path FROM '+expected).fetchone():
                        raise OSError('restore output membership differs')
                status('verifying')
                qualification = qualify(root) if qualify is not None else None
                result = {'snapshot':snapshot, 'namespace':body['namespace'],
                    'checkpoint_sha256':binding['checkpoint_sha256'], 'layout_sha256':binding['layout_sha256'],
                    'operation':str(home), 'repository_integrity':integrity, 'restored':True,
                    'lattice_detachment_verified':False, 'qualification':qualification}
                if not published:
                    sync_tree_directories(root)
                    atomic(home/'verified.json',result)
                    status('publishing')
                    if self.repo.fault:
                        self.repo.fault('restore-before-publication',str(destination))
                    if destination.exists() or destination.is_symlink():
                        raise FileExistsError(destination)
                    publish_materialization(stage,destination)
                    sync_directory(destination.parent)
                    sync_directory(home)
                    if self.repo.fault:
                        self.repo.fault('restore-after-publication',str(destination))
                atomic(home/'result.json',result)
                status('complete',result=result)
                return result
            except BaseException as error:
                status('failed',failure={'type':type(error).__name__,'message':str(error)})
                raise
