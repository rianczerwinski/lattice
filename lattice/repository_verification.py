"""Read-side repository validation and bounded, oldest-first integrity coverage.

No namespace builder is called. Qualification does not imply old-byte freshness
or Lattice semantic completeness. Known corruption blocks the entire repository
conservatively, including checkpoints that may share native deduplicated packs.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
import sqlite3
import time
import uuid

from .canonical import canonical_bytes, strict_json_loads
from .repository_listing import snapshot_rows
from .snapshot_repository import RepositoryIntegrityError, atomic, document, exact_id, identity, sha
from .snapshot_index import checked_path, DEFAULT_LIMITS, SnapshotCancelled, SnapshotResourceRefusal
from .verifier_workspace import VerifierWorkspace, observed_catalog


def scrub_state(store, *, max_records=None):
    """Reconstruct exact checks from bounded authenticated native metadata.

    These are native admission records, not a second mutable job catalog. An
    unreadable record or exhausted reconstruction budget is unavailable proof.
    Legacy success receipts cannot resolve checks introduced by this protocol.
    """
    if max_records is None:
        max_records = store.scrub_metadata_records
    if type(max_records) is not int or max_records <= 0:
        raise ValueError('positive scrub metadata reconstruction bound required')
    intents, resolutions, corrupt = {}, {}, []
    count = 0
    resolved = {}
    for purpose, member in (('scrub-intent','scrub-intent.json'), ('scrub','scrub.json'), ('health','health.json')):
        for item in store.repo.snapshots('lattice-purpose:'+purpose):
            count += 1
            if count > max_records:
                raise OSError('scrub metadata reconstruction bound exceeded')
            store.repo.check()
            native = exact_id(item['id'])
            value = document(store.repo.dump(native, member))
            if not isinstance(value, dict):
                raise OSError('scrub metadata must be an object')
            if value['repository_id'] != store.repo.repository_id:
                raise OSError('scrub metadata repository differs')
            if purpose == 'scrub-intent':
                if value.get('contract_version') != 'LatticeScrubIntent/1.0':
                    raise OSError('unsupported scrub intent')
                exact_id(value['snapshot'])
                exact_id(value['checker_sha256'])
                if not isinstance(value['check_id'], str) or len(value['check_id']) != 32 or any(c not in '0123456789abcdef' for c in value['check_id']):
                    raise OSError('invalid scrub check identity')
                if type(value['byte_count']) is not int or value['byte_count'] < 0:
                    raise OSError('invalid scrub check size')
                intents[native] = value
            elif purpose == 'health' and value.get('repository_blocked') is True:
                # A demonstrated legacy or current corruption finding is sticky.
                if 'intent_snapshot' not in value:
                    exact_id(value['failed_snapshot'])
                    corrupt.append(value)
            if purpose != 'scrub-intent' and 'intent_snapshot' in value:
                if value.get('outcome') != ('success' if purpose == 'scrub' else 'corruption'):
                    raise OSError('scrub resolution purpose differs')
                resolutions.setdefault(exact_id(value['intent_snapshot']), []).append(value)
    pending = {}
    for native, intent in intents.items():
        found = resolutions.pop(native, [])
        if not found:
            pending[native] = intent
        for record in found:
            if any(record.get(key) != intent[key] for key in ('repository_id','snapshot','check_id','byte_count','checker_sha256')) or record.get('intent_sha256') != sha(canonical_bytes(intent)):
                raise OSError('scrub resolution intent binding differs')
            if record.get('outcome') not in ('success','corruption'):
                raise OSError('unsupported scrub resolution')
            if record['outcome'] == 'corruption' and (record.get('repository_blocked') is not True or record.get('failed_snapshot') != intent['snapshot']):
                raise OSError('corruption resolution lacks finding')
            if record['outcome'] == 'success' and (type(record.get('verified_epoch')) not in (int,float) or not 0 < record['verified_epoch'] <= time.time()):
                raise OSError('invalid scrub verification epoch')
            if record['outcome'] == 'corruption':
                corrupt.append(record)
        if found:
            resolved[native] = found[0]
        if len({canonical_bytes(record) for record in found}) > 1:
            raise OSError('ambiguous scrub resolution')
    if resolutions:
        raise OSError('scrub resolution has no intent')
    return {'intents':intents, 'pending':pending, 'resolved':resolved, 'corrupt':corrupt, 'metadata_records':count}


def health(store, *, recovery=False):
    """Block new qualification, while allowing explicit recovery with warnings."""
    try:
        store.db.execute('CREATE TABLE IF NOT EXISTS health(snapshot TEXT PRIMARY KEY,raw BLOB NOT NULL)')
        if store.db.execute('SELECT 1 FROM health LIMIT 1').fetchone():
            raise RepositoryIntegrityError('known repository corruption: retained health finding')
        state = scrub_state(store)
        if state['corrupt']:
            raise RepositoryIntegrityError('known repository corruption: '+state['corrupt'][0]['failed_snapshot'])
        if state['pending']:
            raise OSError('repository integrity unavailable: unresolved scrub intent')
        return {'state':'healthy', 'metadata_records':state['metadata_records']}
    except (OSError, ValueError, KeyError, TypeError) as error:
        if isinstance(error, RepositoryIntegrityError):
            outcome = 'corrupt'
        else:
            outcome = 'unavailable'
        if recovery:
            return {'state':outcome,'warning':str(error)}
        if outcome == 'corrupt':
            raise
        raise OSError('repository integrity unavailable: '+str(error)) from error


def verify_namespace(store, body, *, expected=None, recovery=False):
    """Independent graph read, location binding and optional external oracle.

    `expected` is a complete planted/application-derived namespace, not the
    producer's changed-row stream. Omitting it makes no completeness claim.
    Old payloads are deliberately not read, rehashed or timestamp-refreshed.
    """
    if body['repository_id'] != store.repo.repository_id:
        raise OSError('wrong checkpoint repository')
    inputs = {'checkpoint': body, 'checkpoint_sha256': sha(canonical_bytes(body)), 'recovery': recovery,
              'external_membership_supplied': expected is not None}
    with VerifierWorkspace(store.repo, __file__, inputs, store.catalog_bytes, recovery=recovery) as work, \
            observed_catalog(store.db), closing(work.database()) as seen, seen:
        integrity = health(store, recovery=recovery)
        # Disk-backed sets share the existing explicit catalog bound. Native
        # existence is always freshly observed, never inferred from this cache.
        seen.execute('PRAGMA temp_store=FILE')
        seen.execute('PRAGMA cache_size=-2048')
        seen.execute('PRAGMA mmap_size=0')
        seen.execute('PRAGMA max_page_count='+str(max(1, store.catalog_bytes//4096)))
        seen.executescript('CREATE TABLE native(id TEXT PRIMARY KEY); CREATE TABLE required(id TEXT PRIMARY KEY); CREATE TABLE ancestors(id TEXT PRIMARY KEY); CREATE TABLE nodes(id TEXT PRIMARY KEY); CREATE TABLE paths(path TEXT PRIMARY KEY,digest TEXT,size INTEGER); CREATE TABLE parents(path TEXT PRIMARY KEY);')
        with closing(snapshot_rows(store.repo, 'lattice-purpose:data', max_bytes=store.catalog_bytes)) as listing:
            for item in listing:
                try:
                    seen.execute('INSERT INTO native VALUES(?)', (item['id'],))
                except sqlite3.IntegrityError as error:
                    raise OSError('duplicate native snapshot identity') from error
        def require(receipts):
            if 'compaction' in body:
                if body['parent'] is not None or body['parent_sha256'] is not None:
                    raise OSError('compaction checkpoint must be parent-free')
                # Candidate covers must bind original location epochs, not just
                # snapshot presence. A warm catalog must detect receipt renewal
                # before a fresh loader imports the changed epoch into locations.
                for receipt in receipts:
                    native, epoch = exact_id(receipt['snapshot']), receipt['verified_epoch']
                    row = store.db.execute('SELECT raw FROM imported WHERE snapshot=?',(native,)).fetchone()
                    if (receipt['repository_id'] != store.repo.repository_id or row is None
                            or sha(row[0]) != receipt['intent_sha256']
                            or type(epoch) not in (int,float) or not 0 < epoch < float('inf')
                            or store.db.execute('SELECT 1 FROM locations WHERE snapshot=? AND verified!=? LIMIT 1',
                                                (native,epoch)).fetchone()):
                        raise OSError('compaction batch receipt binding/verification epoch differs')
            seen.executemany('INSERT OR IGNORE INTO required VALUES(?)',
                             ((exact_id(receipt['snapshot']),) for receipt in receipts))
        require(body['batches'])
        parent = body['parent']
        immediate_parent = True
        while parent is not None:
            store.repo.check()
            exact_id(parent)
            if seen.execute('SELECT 1 FROM ancestors WHERE id=?', (parent,)).fetchone() or not seen.execute('SELECT 1 FROM native WHERE id=?', (parent,)).fetchone():
                raise OSError('checkpoint ancestor missing/cyclic')
            seen.execute('INSERT INTO ancestors VALUES(?)', (parent,))
            old = store.load(parent)
            if immediate_parent and sha(canonical_bytes(old)) != body['parent_sha256']:
                raise OSError('checkpoint parent binding differs')
            immediate_parent = False
            require(old['batches'])
            parent = old['parent']
        if seen.execute('SELECT id FROM required EXCEPT SELECT id FROM native LIMIT 1').fetchone():
            raise OSError('checkpoint batch dependency missing')
        stack = [(body['namespace'], '')] if body['namespace'] is not None else []
        count, total, oldest = 0, 0, None
        while stack:
            store.repo.check()
            digest, prefix = stack.pop()
            exact_id(digest)
            try:
                seen.execute('INSERT INTO nodes VALUES(?)', (digest,))
            except sqlite3.IntegrityError as error:
                raise OSError('namespace cycle/repeated node') from error
            row = store.db.execute('SELECT raw FROM nodes WHERE digest=?', (digest,)).fetchone()
            if row is None or sha(row[0]) != digest:
                raise OSError('namespace node missing/corrupt')
            locations = store.db.execute('SELECT snapshot FROM locations WHERE digest=? AND member=?', (digest, 'n_'+digest))
            if not any(seen.execute('SELECT 1 FROM required WHERE id=?', (native[0],)).fetchone() for native in locations):
                raise OSError('namespace node batch dependency missing')
            value = strict_json_loads(row[0])
            if canonical_bytes(value) != row[0]:
                raise OSError('noncanonical namespace node')
            if set(value) == {'children'}:
                if not isinstance(value['children'], dict) or not 1 <= len(value['children']) <= 16 or len(prefix) >= 64:
                    raise OSError('invalid namespace branch')
                for branch, child in value['children'].items():
                    if branch not in '0123456789abcdef' or len(branch) != 1:
                        raise OSError('invalid namespace radix')
                    stack.append((child, prefix+branch))
                continue
            if set(value) != {'leaf'}:
                raise OSError('invalid namespace node')
            entry = value['leaf']
            if set(entry) != {'path','sha256','byte_count','snapshot','member','verified_epoch'}:
                raise OSError('invalid namespace leaf')
            name = checked_path(entry['path'], DEFAULT_LIMITS)
            if not sha(entry['path'].encode()).startswith(prefix):
                raise OSError('namespace leaf routed to wrong branch')
            digest, size = exact_id(entry['sha256']), entry['byte_count']
            if type(size) is not int or size < 0 or not seen.execute('SELECT 1 FROM required WHERE id=?', (entry['snapshot'],)).fetchone():
                raise OSError('namespace object dependency missing')
            stored = store.db.execute('SELECT digest,size,verified FROM locations WHERE snapshot=? AND member=?', (entry['snapshot'],entry['member'])).fetchone()
            if stored != (digest,size,entry['verified_epoch']):
                raise OSError('namespace object binding/verification epoch differs')
            if not isinstance(entry['verified_epoch'], (int,float)) or entry['verified_epoch'] <= 0:
                raise OSError('unknown/invalid admission verification epoch')
            try:
                seen.execute('INSERT INTO paths VALUES(?,?,?)', (name,digest,size))
            except sqlite3.IntegrityError as error:
                raise OSError('duplicate namespace path') from error
            parts = name.split('/')
            seen.executemany('INSERT OR IGNORE INTO parents VALUES(?)', (('/'.join(parts[:i]),) for i in range(1,len(parts))))
            count += 1
            total += size
            oldest = min(oldest, entry['verified_epoch']) if oldest else entry['verified_epoch']
        # Reject file/directory prefix conflicts before any restore allocation.
        if seen.execute('SELECT 1 FROM paths JOIN parents USING(path) LIMIT 1').fetchone():
            raise OSError('namespace file/directory prefix conflict')
        if expected is not None:
            seen.execute('CREATE TABLE expected(path TEXT PRIMARY KEY,digest TEXT,size INTEGER)')
            seen.executemany('INSERT INTO expected VALUES(?,?,?)', ((name,v[0],v[1]) for name,v in expected.items()))
            if seen.execute('SELECT * FROM paths EXCEPT SELECT * FROM expected').fetchone() or seen.execute('SELECT * FROM expected EXCEPT SELECT * FROM paths').fetchone():
                raise OSError('namespace disagrees with independent expected membership')
        conclusion = {'repository_integrity':integrity, 'namespace_consistent':True, 'external_membership_compared':expected is not None,
            'file_count':count, 'logical_bytes':total, 'oldest_admission_verified_epoch':oldest,
            'inherited_bytes_freshly_verified':False, 'lattice_semantics_verified':False}
        anchor = seen.execute('SELECT id FROM required ORDER BY id LIMIT 1').fetchone()
        work.conclude(seen, conclusion, native_snapshot=anchor[0] if anchor else None)
    return conclusion


class Scrubber:
    """Bounded native batches ordered by actual check or first enrollment time.

    New arrivals queue behind older work. Successful coverage receipts also live
    in the repository, so losing a derived catalog cannot erase completed proof.
    """
    def __init__(self, store):
        self.store, self.repo = store, store.repo
        store.db.executescript('''CREATE TABLE IF NOT EXISTS coverage(snapshot TEXT PRIMARY KEY,bytes INTEGER NOT NULL,
            enrolled REAL NOT NULL,last_verified REAL NOT NULL,checked_bytes INTEGER NOT NULL DEFAULT 0,error TEXT);
            CREATE TABLE IF NOT EXISTS scrub_imported(snapshot TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS scrub_meta(key TEXT PRIMARY KEY,value INTEGER);''')
        store.db.commit()

    def enroll(self, *, max_batches=256, deadline=None):
        # Native listing is output-bounded. Manifest import is separately bounded
        # so a fresh operator cannot turn one scrub opportunity into a full read.
        imported, complete = 0, True
        for snapshot in snapshot_rows(self.repo, 'lattice-purpose:data', max_bytes=self.store.catalog_bytes):
            native = exact_id(snapshot['id'])
            if self.store.db.execute('SELECT 1 FROM coverage WHERE snapshot=?',(native,)).fetchone():
                continue
            if imported >= max_batches or deadline is not None and time.monotonic() >= deadline:
                complete = False
                break
            manifest = document(self.repo.dump(native, 'batch.json'))
            size = sum(v['byte_count'] for v in manifest['files'].values())
            self.store.db.execute('INSERT INTO coverage(snapshot,bytes,enrolled,last_verified) VALUES(?,?,?,0)', (native,size,time.time()))
            self.store.db.commit()
            imported += 1
        state = scrub_state(self.store)
        for snapshot in self.repo.snapshots('lattice-purpose:scrub'):
            native = exact_id(snapshot['id'])
            if self.store.db.execute('SELECT 1 FROM scrub_imported WHERE snapshot=?',(native,)).fetchone():
                continue
            if imported >= max_batches or deadline is not None and time.monotonic() >= deadline:
                complete = False
                break
            record = document(self.repo.dump(native, 'scrub.json'))
            if record['repository_id'] != self.repo.repository_id:
                raise OSError('scrub receipt repository differs')
            if 'intent_snapshot' in record and state['resolved'].get(record['intent_snapshot']) != record:
                raise OSError('scrub coverage lacks exact resolved intent')
            row = self.store.db.execute('SELECT bytes FROM coverage WHERE snapshot=?',(record['snapshot'],)).fetchone()
            if row is None:
                complete = False  # Defer until this population has been enrolled.
                continue
            if row[0] != record['byte_count'] or not 0 < record['verified_epoch'] <= time.time():
                raise OSError('scrub receipt counts/time differ')
            self.store.db.execute('UPDATE coverage SET last_verified=max(last_verified,?),checked_bytes=bytes WHERE snapshot=?',
                                  (record['verified_epoch'],record['snapshot']))
            self.store.db.execute('INSERT INTO scrub_imported VALUES(?)',(native,))
            self.store.db.commit()
            imported += 1
        self.store.db.execute("INSERT OR REPLACE INTO scrub_meta VALUES('enrollment_complete',?)", (int(complete),))
        self.store.db.commit()

    def status(self):
        total, checked, remaining, oldest = self.store.db.execute('''SELECT coalesce(sum(bytes),0),coalesce(sum(checked_bytes),0),
            coalesce(sum(CASE WHEN checked_bytes=0 THEN bytes ELSE 0 END),0),min(nullif(last_verified,0)) FROM coverage''').fetchone()
        enrollment = self.store.db.execute("SELECT value FROM scrub_meta WHERE key='enrollment_complete'").fetchone()
        return {'population_bytes':total, 'checked_bytes':checked, 'remaining_initial_coverage_bytes':remaining,
                'enrollment_complete':bool(enrollment and enrollment[0]),
                'oldest_verified_epoch':oldest, 'oldest_age_seconds':time.time()-oldest if oldest else None,
                'unknown_age_population':self.store.db.execute('SELECT count(*) FROM coverage WHERE last_verified=0').fetchone()[0],
                'failed_batches':self.store.db.execute('SELECT count(*) FROM coverage WHERE error IS NOT NULL').fetchone()[0],
                'basis':'enrolled logical batches; actual check/enrollment order; daily opportunity is not daily coverage'}

    @contextmanager
    def _payload_scope(self, intent):
        from .payload_scratch import PayloadScratch
        previous = getattr(self.repo, 'payload_scratch', None)
        binding = {'repository_id': self.repo.repository_id, 'check_id': intent['check_id'],
                   'intent_sha256': sha(canonical_bytes(intent))}
        with closing(PayloadScratch(self.repo.path, self.repo.control, 'scrub-' + intent['check_id'],
                binding, self.repo._operation)) as scratch:
            self.repo.payload_scratch = scratch
            try:
                yield scratch
            finally:
                self.repo.payload_scratch = previous

    def _check(self, intent_native, intent):
        with self._payload_scope(intent):
            return self._check_payload(intent_native, intent)

    def _check_payload(self, intent_native, intent):
        """Resolve one previously admitted intent, preserving result on ack loss."""
        native, size = intent['snapshot'], intent['byte_count']
        path = self.repo.control / ('scrub-resolution-'+intent['check_id']+'.json')
        corruption = None
        if path.exists():
            record = document(path)
        else:
            try:
                self.repo.read_batch(native)
            except RepositoryIntegrityError as error:
                corruption = error
                record = {**intent, 'intent_snapshot':intent_native, 'intent_sha256':sha(canonical_bytes(intent)),
                          'outcome':'corruption','repository_blocked':True,'failed_snapshot':native,
                          'reason':str(error),'observed_epoch':time.time()}
            except (OSError, SnapshotCancelled, SnapshotResourceRefusal) as error:
                atomic(self.repo.control/'scrub-status.json', {**self.status(), 'outcome':'unavailable',
                       'active_snapshot':native,'check_id':intent['check_id'],
                       'error':{'type':type(error).__name__,'message':str(error)}})
                raise
            else:
                record = {**intent,'intent_snapshot':intent_native, 'intent_sha256':sha(canonical_bytes(intent)),
                          'outcome':'success','verified_epoch':time.time()}
            atomic(path, record)
        if any(record.get(k) != v for k,v in intent.items()) or record.get('intent_snapshot') != intent_native or record.get('intent_sha256') != sha(canonical_bytes(intent)):
            raise OSError('retained scrub resolution binding differs')
        if record['outcome'] == 'corruption':
            self.store.db.execute('UPDATE coverage SET error=? WHERE snapshot=?',(record['reason'],native))
            self.store.db.execute('CREATE TABLE IF NOT EXISTS health(snapshot TEXT PRIMARY KEY,raw BLOB NOT NULL)')
            self.store.db.execute('INSERT OR IGNORE INTO health VALUES(?,?)',('local:'+intent['check_id'],canonical_bytes(record)))
            self.store.db.commit()
            purpose, member = 'health','health.json'
        else:
            purpose, member = 'scrub','scrub.json'
        # Deterministic unit and retained bytes reconcile intent/native ack loss.
        receipt = self.repo.admit('scrubresult'+intent['check_id'], {member:(path,*identity(path))}, purpose=purpose, operation_lease=self.repo._operation)
        if record['outcome'] == 'corruption':
            raise corruption or RepositoryIntegrityError('known repository corruption: '+record['reason'])
        self.store.db.execute('INSERT OR IGNORE INTO scrub_imported VALUES(?)',(receipt['snapshot'],))
        self.store.db.execute('UPDATE coverage SET last_verified=?,checked_bytes=bytes,error=NULL WHERE snapshot=?',(record['verified_epoch'],native))
        self.store.db.commit()
        atomic(self.repo.control/'scrub-status.json',self.status())
        self._retire_resolution(intent, record, receipt)
        return size

    def _retire_resolution(self, intent, record, receipt, *, max_seconds=10):
        if (record.get('outcome') != 'success' or record.get('intent_sha256') != sha(canonical_bytes(intent))
                or receipt['repository_id'] != self.repo.repository_id
                or receipt['files'] != {'scrub.json': {'sha256': sha(canonical_bytes(record)), 'byte_count': len(canonical_bytes(record))}}):
            raise OSError('scrub disposal requires exact successful admitted resolution')
        with self._payload_scope(intent) as scratch:
            binding = {'repository_id': self.repo.repository_id, 'check_id': intent['check_id'],
                       'intent_sha256': sha(canonical_bytes(intent))}
            scratch.authorize({'outcome': 'success', 'binding': binding,
                'repository_id': self.repo.repository_id, 'snapshot': intent['snapshot'],
                'request_sha256': sha(canonical_bytes(intent)), 'checkpoint_sha256': sha(canonical_bytes(record)),
                'receipt_sha256': sha(canonical_bytes(receipt))})
            # Cleanup failure never rewrites a successful coverage observation.
            try:
                result = scratch.retire(max_seconds=max_seconds)
            except Exception as error:
                result = {'state': 'pending', 'error': {'type': type(error).__name__, 'message': str(error)}}
            atomic(self.repo.control / ('scrub-retirement-' + intent['check_id'] + '.json'), result)

    def retire_resolved(self, state=None):
        """Reconcile acknowledgment/cleanup loss without another target read."""
        from .payload_scratch import drain
        deadline = time.monotonic() + 10
        catalog = self.repo.control / 'payload-scratch.sqlite3'
        if not catalog.exists():
            return
        with closing(sqlite3.connect(catalog)) as db:
            unacknowledged = {row[0] for row in db.execute("SELECT id FROM scopes WHERE authority IS NULL AND id LIKE 'scrub-%'")}
        if state is None:
            # Already admitted local resolution receipts close the narrow crash
            # gap before authority publication, without another native census.
            state = {'intents': {}, 'resolved': {}}
            for scope in unacknowledged:
                check_id = scope.removeprefix('scrub-')
                intent_path = self.repo.control / ('scrub-intent-' + check_id + '.json')
                record_path = self.repo.control / ('scrub-resolution-' + check_id + '.json')
                if intent_path.exists() and record_path.exists():
                    intent, record = document(intent_path), document(record_path)
                    native = record['intent_snapshot']
                    state['intents'][native], state['resolved'][native] = intent, record
        for native, record in state['resolved'].items():
            intent = state['intents'][native]
            if 'scrub-' + intent['check_id'] not in unacknowledged or record['outcome'] != 'success':
                continue
            path = self.repo.control / ('batch-scrubresult' + intent['check_id']) / 'receipt.json'
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            if path.exists():
                self._retire_resolution(intent, record, document(path), max_seconds=remaining)
        return drain(self.repo.path, self.repo.control, self.repo._operation, max_seconds=max(0, deadline-time.monotonic()))

    def recover(self, check_id, *, max_bytes, max_seconds, operation_lease=None):
        """Explicit bounded resolution; ordinary backup never clears pending work.

        A fresh control rechecks the target; a retained local result reconciles
        exact native acknowledgement loss without regenerating incidental times.
        """
        self._budgets(max_bytes,max_seconds,256)
        with self.repo.operation(operation_lease), self.repo.locked():
            started = time.monotonic()
            state = scrub_state(self.store)
            matches = [(n,v) for n,v in state['intents'].items() if v['check_id']==check_id]
            if len(matches) != 1:
                raise OSError('exact scrub recovery intent missing/ambiguous')
            native, intent = matches[0]
            # Never let a subsequent successful read erase a known finding.
            if state['corrupt']:
                raise RepositoryIntegrityError('known repository corruption: recovery cannot erase finding')
            self.enroll(max_batches=256,deadline=started+max_seconds)
            resolved = state['resolved'].get(native)
            if resolved is not None:
                self.retire_resolved(state)
                # Native result already exists: do not mint another observation
                # epoch or repeat a target read after acknowledgement loss.
                return {**self.status(),'recovered_check_id':check_id,'resolution':resolved}
            if intent['checker_sha256'] != identity(__file__)[0]:
                raise OSError('pending scrub checker differs; explicit compatible recovery required')
            if time.monotonic()-started >= max_seconds or intent['byte_count'] > max_bytes:
                raise SnapshotResourceRefusal('scrub recovery exceeds selected budget')
            self._check(native,intent)
            return {**self.status(),'recovered_check_id':check_id}

    @staticmethod
    def _budgets(max_bytes,max_seconds,max_enroll_batches):
        if type(max_bytes) is not int or max_bytes <= 0 or not isinstance(max_seconds,(int,float)) or max_seconds <= 0 or type(max_enroll_batches) is not int or max_enroll_batches <= 0:
            raise ValueError('positive bounded scrub budgets required')

    def step(self, *, max_bytes, max_seconds, max_enroll_batches=256, operation_lease=None):
        self._budgets(max_bytes,max_seconds,max_enroll_batches)
        with self.repo.operation(operation_lease), self.repo.locked():
            started, consumed, complete = time.monotonic(), 0, 0
            health(self.store)
            self.retire_resolved()
            self.enroll(max_batches=max_enroll_batches, deadline=started+max_seconds)
            frontier = self.store.db.execute('''SELECT snapshot,bytes FROM coverage
                ORDER BY CASE WHEN last_verified=0 THEN enrolled ELSE last_verified END,snapshot''')
            for native, size in frontier:
                if time.monotonic()-started >= max_seconds or consumed+size > max_bytes:
                    break
                intent = {'contract_version':'LatticeScrubIntent/1.0','repository_id':self.repo.repository_id,
                          'snapshot':native,'byte_count':size,'check_id':uuid.uuid4().hex,
                          'checker_sha256':identity(__file__)[0]}
                path = self.repo.control / ('scrub-intent-'+intent['check_id']+'.json')
                atomic(path,intent)
                try:
                    with self._payload_scope(intent):
                        receipt = self.repo.admit('scrubintent'+intent['check_id'], {'scrub-intent.json':(path,*identity(path))},purpose='scrub-intent', operation_lease=self.repo._operation)
                        consumed += self._check(receipt['snapshot'],intent)
                except (OSError, SnapshotCancelled, SnapshotResourceRefusal) as error:
                    atomic(self.repo.control/'scrub-status.json', {**self.status(),
                           'outcome':'corrupt' if isinstance(error, RepositoryIntegrityError) else 'unavailable',
                           'active_snapshot':native,'check_id':intent['check_id'],
                           'error':{'type':type(error).__name__,'message':str(error)}})
                    raise
                complete += 1
            return {**self.status(),'completed_batches_this_step':complete,'read_bytes_this_step':consumed,
                    'elapsed_seconds':time.monotonic()-started,
                    'time_bound_basis':'checked between metadata/verification/receipt units; native commands retain configured deadlines; retirement opportunities are cooperatively bounded to ten seconds'}
