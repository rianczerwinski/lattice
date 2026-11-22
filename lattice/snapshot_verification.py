"""Independent, read-only Backup/5 capture validation.

No capture verifier, admission reconstruction or recovery-reference extractor is
called. Static DDL and worker models supply schema contracts, not verification
results. History grows in a private SQLite spool; Python holds one bounded row,
CAS document or stream receipt at a time. Exhaustion is an explicit refusal.

This verifies internal consistency, not authenticity against an external seal.
The append ledger stores row images, including migration baselines; it cannot
prove universal event replay, pre-baseline state, or business-state transitions.
HistoricalRestore/1.0 is checked against retained CAS and ledger publications.
No constructor certification or historical filesystem alias is consulted.
"""
from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager, closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
from itertools import zip_longest
import os
from pathlib import Path
import re
import sqlite3
import stat
import tempfile

from lattice.snapshot_index import check_resources, job_connect
from lattice.verifier_workspace import VerifierWorkspace, observed_catalog
from lattice.canonical import canonical_bytes, strict_json_loads, validate_generated_object_envelope
from lattice.run_protocol import MAX_WORKER_EVENT_BYTES, WORKER_EVENT_ADAPTER
from lattice.store import DDL, SCHEMA_VERSION
from lattice.run_budget import DDL as RUN_BUDGET_DDL

SHA = re.compile(r'[0-9a-f]{64}\Z')
SUPPORTED_SCHEMAS = (16, 17, 18)
STATE_TABLES = ('attempts', 'run_attempts', 'run_units', 'invocations', 'runs', 'leases',
                'native_session_leases', 'workflow_commands', 'workflow_triggers',
                'conversations', 'conversation_rounds', 'conversation_executions',
                'conversation_checkpoints', 'conversation_steering', 'conversation_mutations',
                'conversation_imports', 'conversation_import_turns', 'historical_execution_imports',
                'external_operations', 'invocation_batches', 'invocation_batch_members')
EXECUTION_KEYS = {'attempts': 'attempt_id', 'run_attempts': 'attempt_id', 'workflow_commands': 'command_id',
                  'conversation_rounds': 'round_id', 'conversation_imports': 'import_id',
                  'invocations': 'invocation_id', 'runs': 'run_id', 'leases': 'lease_id'}
# Consumer data fields, deliberately not imported from the recovery extractor.
DIRECT = {'context_blocks': 'content_sha256', 'invocations': 'compiled_prompt_sha256',
          'attempts': 'output_sha256', 'artifacts': 'content_sha256',
          'workflow_commands': 'result_sha256', 'conversation_imports': 'result_sha256',
          'workflow_transitions': 'payload_sha256', 'workflow_instances': 'pack_definition_sha256'}
JSON_FIELDS = {'invocations': ('manifest_json',), 'artifacts': ('generated_json',),
               'context_blocks': ('transformation_json',), 'workflow_commands': ('receipt_json', 'arguments_json'),
               'attempts': ('runtime_receipt_json',), 'runs': ('declaration_json', 'authority_json'),
               'run_attempts': ('request_json', 'executor_binding_json'), 'run_units': ('declaration_json',),
               'events': ('payload_json',), 'conversation_rounds': ('request_json',),
               'conversation_executions': ('recovery_json',), 'conversation_checkpoints': ('content_json',),
               'provider_qualifications': ('receipt_json',)}
PROOF_LIMITS = (
    'Internal consistency only: a fully rewritten database/chain/manifest needs an external trusted seal to detect.',
    'Latest row images and historical row identities are checked; migration baselines prevent universal semantic replay.',
    'Static current-runtime DDL and worker payload models are shared protocol definitions; verification algorithms are independent.',
    'Filesystem must remain an immutable published generation during validation; no hostile concurrent writer fence is claimed.',
    'Retained raw tails are diagnostic interval observations; no input replay, process ownership or native continuation is authorized.',
    'Receipt publication detachment is verified; runtime startup hooks, process fencing and explicit later continuation are separate obligations.',
)
RECEIPT_EXTENSION_INPUTS = (
    'versioned receipt contract and canonical location or sealed database reference',
    'receipt immutable artifact identity, exact bytes/hash and enclosing source binding',
    'source snapshot artifact_id and manifest SHA-256, sealed database SHA-256, admission descriptor SHA-256',
    'finite event cursor and captured active/pending native row keys and row hashes',
    'inherited receipt references/hashes with ancestry and cycle rules',
    'destination database identity and enforced historical-detachment/startup admission state',
)


class SnapshotValidationError(OSError):
    """A specific capture claim disagrees with independently read evidence."""


@dataclass(frozen=True)
class ValidationLimits:
    document_bytes: int = 16 * 1024 * 1024
    row_bytes: int = 64 * 1024
    path_bytes: int = 4096
    path_depth: int = 256
    spool_bytes: int = 1024 * 1024 * 1024

    def __post_init__(self):
        if any(type(x) is not int or x <= 0 for x in vars(self).values()):
            raise ValueError('validation limits must be positive integers')


def fail(message):
    raise SnapshotValidationError(message)


def digest(raw):
    check_resources()
    return hashlib.sha256(raw).hexdigest()


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def path_name(value, limits):
    if not isinstance(value, str) or not value or len(value) > limits.path_bytes:
        fail('invalid/resource-limited relative path')
    parts = value.split('/')
    if len(value.encode()) > limits.path_bytes or len(parts) > limits.path_depth or any(x in ('', '.', '..') for x in parts) or '\0' in value:
        fail('invalid/resource-limited relative path')
    return value


def regular(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    if not stat.S_ISREG(os.fstat(descriptor).st_mode):
        os.close(descriptor)
        fail('nonregular validation input')
    return os.fdopen(descriptor, 'rb')


def file_identity(path):
    h, size = hashlib.sha256(), 0
    with regular(path) as stream:
        while raw := stream.read(1024 * 1024):
            check_resources()
            h.update(raw)
            size += len(raw)
    check_resources()
    return h.hexdigest(), size


def document(path, limits):
    with regular(path) as stream:
        if os.fstat(stream.fileno()).st_size > limits.document_bytes:
            fail('document resource limit exceeded')
        raw = stream.read(limits.document_bytes + 1)
    if len(raw) > limits.document_bytes:
        fail('document resource limit exceeded')
    return raw


def stream_rows(root, name, descriptor, limits, *, source_path=None):
    if not isinstance(descriptor, dict) or set(descriptor) != {'path', 'encoding', 'sha256', 'byte_count', 'item_count'} or descriptor['path'] != name or descriptor['encoding'] != 'canonical-jsonl-v1':
        fail('stream descriptor malformed: ' + name)
    if any(type(descriptor[x]) is not int or descriptor[x] < 0 for x in ('byte_count', 'item_count')) or not isinstance(descriptor['sha256'], str) or not SHA.fullmatch(descriptor['sha256']):
        fail('stream descriptor counts/digest malformed: ' + name)
    h, size, count = hashlib.sha256(), 0, 0
    with regular(source_path if source_path is not None else root / name) as source:
        while raw := source.readline(limits.row_bytes + 1):
            check_resources()
            if len(raw) > limits.row_bytes or not raw.endswith(b'\n'):
                fail('stream row resource limit/LF: ' + name)
            value = strict_json_loads(raw[:-1])
            if canonical_bytes(value) + b'\n' != raw or not isinstance(value, dict):
                fail('noncanonical stream row: ' + name)
            check_resources()
            h.update(raw)
            size += len(raw)
            count += 1
            if size > descriptor['byte_count'] or count > descriptor['item_count']:
                fail('stream exceeds descriptor: ' + name)
            yield value
    if (h.hexdigest(), size, count) != (descriptor['sha256'], descriptor['byte_count'], descriptor['item_count']):
        fail('stream descriptor disagreement: ' + name)


def bounded_rows(db, table, limits, where='', params=()):
    columns = [x[1] for x in db.execute('PRAGMA table_info(' + quote(table) + ')')]
    size = '+'.join('coalesce(length(CAST(' + quote(x) + ' AS BLOB)),0)' for x in columns)
    select = ','.join('CASE WHEN (' + size + ')<=? THEN ' + quote(x) + ' END' for x in columns)
    for row in db.execute('SELECT (' + size + '),' + select + ' FROM ' + quote(table) + ' ' + where, (limits.document_bytes,) * len(columns) + tuple(params)):
        if row[0] > limits.document_bytes:
            fail('SQLite row resource limit: ' + table)
        yield dict(zip(columns, row[1:]))


def supported_schema(sealed):
    if SCHEMA_VERSION not in SUPPORTED_SCHEMAS:
        fail('unsupported runtime schema; independent support is limited to schemas 16, 17 and 18')
    migrations = list(sealed.execute('SELECT version,applied_at FROM schema_migrations ORDER BY version LIMIT 19'))
    version = migrations[-1][0] if migrations else None
    if version not in SUPPORTED_SCHEMAS:
        fail('unsupported schema; independent support is limited to schemas 16, 17 and 18')
    if [r[0] for r in migrations] != list(range(1, version + 1)) or any(not isinstance(r[1], str) or not r[1] for r in migrations):
        fail('migration history differs from supported schema')
    return version


def schema_and_ledger(sealed, spool, manifest, limits):
    version = supported_schema(sealed)
    if manifest.get('schema_version') != version:
        fail('migration history differs from manifest schema')
    # Source DDL is a schema declaration, never a producer verification result.
    with closing(job_connect(':memory:')) as expected:
        # The frozen 16->17 migration preserves all columns/rows/history and
        # widens only this CHECK. Keep the older grammar available under 17.
        states16 = "'reserved','sealed','dispatched','terminal'"
        states17 = states16 + ",'withdrawn'"
        declaration = DDL.replace(states17, states16) if version == 16 else DDL.replace(states16 + ')', states17 + ')')
        if version < 18:
            declaration = declaration.replace(RUN_BUDGET_DDL, '')
        expected.executescript(declaration)
        tables = {r[0] for r in expected.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")}
        observed = {r[0] for r in sealed.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' LIMIT ?", (len(tables)+1,))}
        if tables != observed:
            fail('schema table coverage differs')
        contracts = {}
        for table in sorted(tables):
            wanted = {r[1]: (r[2], r[3], r[5]) for r in expected.execute('PRAGMA table_info(' + quote(table) + ')')}
            info = list(sealed.execute('PRAGMA table_info(' + quote(table) + ')'))
            if wanted != {r[1]: (r[2], r[3], r[5]) for r in info}:
                fail('schema column contract differs: ' + table)
            foreign = lambda db: sorted(tuple(r[2:]) for r in db.execute('PRAGMA foreign_key_list(' + quote(table) + ')'))
            if foreign(sealed) != foreign(expected):
                fail('schema foreign-key contract differs: ' + table)
            keys = [r[1] for r in sorted(info, key=lambda x: x[5]) if r[5]]
            contracts[table] = (set(wanted), keys)
        # Constrained shipped table definitions, including renamed-table quotes;
        # this is not a general SQL equivalence parser.
        normalize = lambda sql: re.sub(r'\s+', '', sql.replace('"external_operations"','external_operations'))
        sql = "SELECT sql FROM sqlite_master WHERE type='table' AND name='external_operations'"
        if normalize(sealed.execute(sql).fetchone()[0]) != normalize(expected.execute(sql).fetchone()[0]):
            fail('external operation schema CHECK/definition differs')
    if sealed.execute('PRAGMA integrity_check').fetchone()[0] != 'ok' or sealed.execute('PRAGMA foreign_key_check').fetchone() is not None:
        fail('SQLite integrity/foreign-key failure')
    tracked = tables - {'events', 'ledger_changes', 'append_integrity', 'schema_migrations'}
    spool.executescript('''CREATE TABLE latest(table_name TEXT,key BLOB,row BLOB,deleted INTEGER,PRIMARY KEY(table_name,key));
                           CREATE TABLE seen(stream TEXT,seq INTEGER,PRIMARY KEY(stream,seq));''')
    for row in bounded_rows(sealed, 'events', limits, 'ORDER BY seq'):
        payload = strict_json_loads(row['payload_json'])
        if not isinstance(payload, dict) or digest(row['payload_json'].encode()) != row['payload_sha256']:
            fail('event payload identity differs')
    for row in bounded_rows(sealed, 'ledger_changes', limits, 'ORDER BY seq'):
        table = row['table_name']
        if table not in tracked:
            fail('ledger names unsupported table')
        names, keys = contracts[table]
        key = strict_json_loads(row['primary_key_json'])
        if not isinstance(key, dict) or set(key) != set(keys):
            fail('ledger primary identity differs')
        operation = row['operation']
        value = None if row['row_json'] is None else strict_json_loads(row['row_json'])
        if operation not in ('baseline', 'insert', 'update', 'delete') or (operation == 'delete') != (value is None):
            fail('ledger operation/row differs')
        # Earlier migrations legitimately retain narrower row images. Their
        # later baselines must still resolve to the complete present row below.
        if value is not None and (not isinstance(value, dict) or not set(keys) <= value.keys() or not value.keys() <= names or {x: value[x] for x in keys} != key):
            fail('ledger row/key identity differs')
        spool.execute('INSERT OR REPLACE INTO latest VALUES(?,?,?,?)', (table, canonical_bytes(key), canonical_bytes(value), int(value is None)))
    previous = '0' * 64
    counts = {'event': 0, 'ledger-change': 0}
    columns = {'event': ('seq','event_id','project_id','event_type','subject_type','subject_id','payload_json','payload_sha256','occurred_at'),
               'ledger-change': ('seq','change_id','table_name','operation','primary_key_json','row_json','occurred_at')}
    for chain in bounded_rows(sealed, 'append_integrity', limits, 'ORDER BY seq'):
        kind = chain['stream']
        if kind not in columns or chain['prev_sha256'] != previous:
            fail('append chain continuity differs')
        table = 'events' if kind == 'event' else 'ledger_changes'
        source = next(bounded_rows(sealed, table, limits, 'WHERE seq=?', (chain['source_seq'],)), None)
        if source is None or chain['entry_sha256'] != digest(canonical_bytes([kind, previous, *(source[x] for x in columns[kind])])):
            fail('append source/hash differs')
        spool.execute('INSERT INTO seen VALUES(?,?)', (kind, source['seq']))
        counts[kind] += 1
        previous = chain['entry_sha256']
    for kind, table in (('event', 'events'), ('ledger-change', 'ledger_changes')):
        if counts[kind] != sealed.execute('SELECT count(*) FROM ' + table).fetchone()[0]:
            fail('append source coverage differs')
    for table in sorted(tracked):
        keys = contracts[table][1]
        actual_count = 0
        for row in bounded_rows(sealed, table, limits):
            actual_count += 1
            key = canonical_bytes({x: row[x] for x in keys})
            found = spool.execute('SELECT row,deleted FROM latest WHERE table_name=? AND key=?', (table, key)).fetchone()
            if found != (canonical_bytes(row), 0):
                fail('current-view differs from append ledger: ' + table)
        if actual_count != spool.execute('SELECT count(*) FROM latest WHERE table_name=? AND deleted=0', (table,)).fetchone()[0]:
            fail('current-view membership differs: ' + table)
    counts['withdrawn_external_operations'] = withdrawals(sealed, limits, version)
    return contracts, counts


def withdrawals(db, limits, version):
    """Independently interpret the never-executed terminal disposition.

    At most three rows are decoded per lifecycle/fence to reject extras, with
    scalar indexed existence checks for execution. No Store identity/lifecycle
    helper or the separate execution verifier supplies the verdict.
    """
    count = 0
    def exactly(where, params, kinds):
        rows = iter(bounded_rows(db,'events',limits,'WHERE '+where+' ORDER BY seq LIMIT 3',params))
        result = []
        for kind in kinds:
            row = next(rows,None)
            if row is None or row['event_type'] != kind:
                fail('withdrawn operation lifecycle/fence order differs')
            result.append(row)
        if next(rows,None) is not None:
            fail('withdrawn operation has extra lifecycle/fence evidence')
        return result
    for row in bounded_rows(db,'external_operations',limits,"WHERE state='withdrawn'"):
        if version < 17 or row['invocation_id'] is not None:
            fail('withdrawn operation has invocation/unsupported state')
        request = strict_json_loads(row['request_json'])
        if (not isinstance(request,dict) or canonical_bytes(request).decode() != row['request_json']
                or digest(row['request_json'].encode()) != row['request_sha256']
                or any(request.get(k) != row[k] for k in ('external_project_key','operation_key','idempotency_key','actor','workflow_role'))):
            fail('withdrawn operation request identity differs')
        project = db.execute('SELECT project_id FROM external_projects WHERE external_project_key=?',(row['external_project_key'],)).fetchone()
        if project is None:
            fail('withdrawn operation project mapping missing')
        full = digest(canonical_bytes({k:row[k] for k in ('external_project_key','operation_key','request_sha256')}))
        batch = 'batch_' + full[:32]
        draft = 'draft_' + digest(canonical_bytes({'batch_id':batch,'spec_id':'direct'}))[:32]
        invocation = 'invocation_' + digest((draft+':1').encode())[:32]
        reserved, withdrawn = exactly('project_id=? AND subject_type=? AND subject_id=?',
            (project[0],'external-operation',row['external_project_key']+':'+row['operation_key']),
            ('execution-submission.reserved','execution-submission.withdrawn'))
        fence, = exactly('subject_type=? AND subject_id=?',('invocation-batch',batch),('execution-submission.withdrawal-fence',))
        if fence['project_id'] != project[0] or not reserved['seq'] < withdrawn['seq'] < fence['seq']:
            fail('withdrawn operation fence order/project differs')
        reservation = strict_json_loads(reserved['payload_json'])
        if any(reservation.get(k) != row[k] for k in ('request_sha256','actor','workflow_role')) or any(k in reservation and reservation[k] != row[k] for k in ('external_project_key','operation_key')):
            fail('withdrawn operation reservation identity differs')
        receipt = strict_json_loads(withdrawn['payload_json'])
        expected = {'contract_version':'ExternalOperationWithdrawalReceipt/1.0',
                    **{k:row[k] for k in ('external_project_key','operation_key','request_sha256','idempotency_key')},
                    'project_id':project[0],'batch_identity':full,'batch_id':batch,'batch_idempotency_key':'external:'+full,
                    'draft_id':draft,'invocation_id':invocation,
                    'authority':{'kind':'operator','boundary':'authenticated-local-operator'}}
        if not isinstance(receipt,dict) or set(receipt) != set(expected) | {'reason','withdrawn_at','receipt_sha256'} or any(receipt.get(k) != v for k,v in expected.items()):
            fail('withdrawn operation receipt identity differs')
        if (not isinstance(receipt['reason'],str) or not receipt['reason'].strip() or receipt['withdrawn_at'] != row['updated_at']
                or not isinstance(receipt['withdrawn_at'],str) or not re.fullmatch(r'\d{8}T\d{6}',receipt['withdrawn_at'])
                or receipt['receipt_sha256'] != digest(canonical_bytes({k:v for k,v in receipt.items() if k!='receipt_sha256'}))):
            fail('withdrawn operation receipt reason/time/hash differs')
        if strict_json_loads(fence['payload_json']) != receipt:
            fail('withdrawn operation fence receipt differs')
        for event in (reserved,withdrawn,fence):
            if canonical_bytes(strict_json_loads(event['payload_json'])).decode() != event['payload_json']:
                fail('withdrawn operation event bytes noncanonical')
        for sql,args in (
            ('SELECT 1 FROM invocation_batches WHERE batch_id=? OR idempotency_key=?',(batch,'external:'+full)),
            ('SELECT 1 FROM invocation_batch_members WHERE batch_id=? OR invocation_id=?',(batch,invocation)),
            ('SELECT 1 FROM drafts WHERE draft_id=? OR invocation_id=?',(draft,invocation)),
            ('SELECT 1 FROM invocations WHERE invocation_id=? OR draft_id=?',(invocation,draft)),
            ('SELECT 1 FROM attempts WHERE invocation_id=?',(invocation,)),
            ("SELECT 1 FROM edges WHERE (source_type='invocation' AND source_id=?) OR (target_type='invocation' AND target_id=?)",(invocation,invocation)),
            ("SELECT 1 FROM events WHERE subject_type IN ('draft','invocation') AND subject_id IN (?,?)",(draft,invocation)),
        ):
            if db.execute(sql+' LIMIT 1',args).fetchone() is not None:
                fail('withdrawn operation has admitted execution evidence')
        count += 1
    for kind in ('execution-submission.withdrawn','execution-submission.withdrawal-fence'):
        if db.execute('SELECT count(*) FROM events WHERE event_type=?',(kind,)).fetchone()[0] != count:
            fail('withdrawn operation orphan receipt/fence differs')
    return count


def collect_refs(value):
    if isinstance(value, str):
        for prefix in ('lattice:blob/', 'loom:blob/'):
            if value.startswith(prefix) and SHA.fullmatch(value[len(prefix):]):
                yield value[len(prefix):]
    elif isinstance(value, dict):
        for child in value.values():
            yield from collect_refs(child)
    elif isinstance(value, list):
        for child in value:
            yield from collect_refs(child)


def required_objects(sealed, spool, root, limits, *, membership=True, cas=None):
    spool.execute('CREATE TABLE refs(digest TEXT PRIMARY KEY,structured INTEGER,native INTEGER)')
    def add(value, structured=0, native=0):
        if not isinstance(value, str) or not SHA.fullmatch(value):
            fail('invalid required CAS identity')
        spool.execute('INSERT INTO refs VALUES(?,?,?) ON CONFLICT(digest) DO UPDATE SET structured=max(structured,excluded.structured),native=max(native,excluded.native)', (value, structured, native))
    def collect(value, native=0):
        for ref in collect_refs(value):
            add(ref, native=native)
    # Typed receipt bodies supply finite dependencies; arbitrary JSON blobs do
    # not become recursive metadata merely because they contain a CAS string.
    for reference in receipt_references(sealed, limits):
        body = receipt_body(root, reference, limits, cas=cas)
        add(reference['content_ref'][13:])
        for source in body['sources'].values():
            add(source['content_ref'][13:])
    for table in sorted(set(DIRECT) | set(JSON_FIELDS) | {'workflow_triggers', 'run_artifacts'}):
        for row in bounded_rows(sealed, table, limits):
            if table in DIRECT and row[DIRECT[table]] is not None:
                add(row[DIRECT[table]], int(table in ('workflow_commands','conversation_imports','workflow_transitions')))
            for column in JSON_FIELDS.get(table, ()):
                if row[column] is not None:
                    value = strict_json_loads(row[column])
                    collect(value)
                    if table == 'provider_qualifications' and isinstance(value, dict) and value.get('contract_version') == 'ConversationRecoveryQualification/1.0':
                        evidence = value.get('evidence_refs', {})
                        if isinstance(evidence, dict):
                            for boundary in ('completed','interrupted'):
                                # Native eligibility consumes direct string slots;
                                # nested user data remains ordinary dependencies.
                                proof = evidence.get(boundary)
                                if isinstance(proof, str):
                                    collect(proof, native=1)
            if table == 'workflow_triggers':
                collect(row['result_ref'])
            if table == 'run_artifacts' and row['state'] == 'present':
                collect(row['storage_locator'])
                for column in ('record_json','regeneration_json'):
                    if row[column] is not None:
                        collect(strict_json_loads(row[column]))
    for ref, structured, native in spool.execute('SELECT digest,structured,native FROM refs WHERE structured=1 OR native=1 ORDER BY digest'):
        raw = _read_cas_object(root, ref, limits, cas=cas)
        if digest(raw) != ref:
            fail('structured required CAS identity differs')
        value = strict_json_loads(raw)
        if structured:
            collect(value)
        if native:
            if not isinstance(value, dict):
                fail('native proof must be an object')
            for part in ('first','continued'):
                journal = value.get(part, {})
                if not isinstance(journal, dict):
                    fail('native proof journal must be an object')
                for channel in ('request','prompt','stdout','terminal','checkpoint'):
                    leaf = journal.get(channel)
                    if isinstance(leaf, str):
                        collect(leaf)
    for ref, in spool.execute('SELECT digest FROM refs ORDER BY digest'):
        if membership:
            present = spool.execute('SELECT sha FROM files WHERE path=?', ('blobs/' + ref[:2] + '/' + ref,)).fetchone() == (ref,)
        else:
            present = _cas_identity(root, ref, cas=cas)[0] == ref
        if not present:
            fail('required CAS missing/corrupt: ' + ref)
    if membership and (spool.execute('SELECT digest FROM refs EXCEPT SELECT digest FROM recovery').fetchone() or spool.execute('SELECT digest FROM recovery EXCEPT SELECT digest FROM refs').fetchone()):
        fail('required CAS membership differs')


class Admissions:
    def __init__(self, sealed, spool, root, limits, manifest, contracts, *, source_path=None, check_projections=True, cas=None):
        self.db, self.spool, self.root, self.limits = sealed, spool, root, limits
        self.rows = iter(stream_rows(root, 'admissions.jsonl', manifest['streams']['admissions.jsonl'], limits, source_path=source_path))
        self.check_projections = check_projections
        self.cas_source = cas
        self.ceiling = sealed.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0]
        self.contracts = contracts
        self.count = 0

    def expect(self, expected):
        actual = next(self.rows, None)
        if actual != expected:
            fail('admission descriptor disagrees with sealed evidence: ' + str(expected.get('kind')))
        self.count += 1

    def events(self, subject, identity, kind):
        for row in bounded_rows(self.db, 'events', self.limits, 'WHERE subject_type=? AND subject_id=? AND event_type=? ORDER BY seq', (subject, identity, kind)):
            yield row['seq'], strict_json_loads(row['payload_json'])

    def cas(self, receipt, key='content_ref'):
        ref, size = receipt.get(key), receipt.get('byte_count')
        if not isinstance(ref, str) or not ref.startswith('lattice:blob/') or not SHA.fullmatch(ref[13:]) or type(size) is not int or size < 0 or size > self.limits.document_bytes:
            fail('admission CAS reference/size invalid')
        if receipt.get('sha256', ref[13:]) != ref[13:] or (key == 'ref' and receipt.get('sha256') != ref[13:]):
            fail('admission CAS address differs')
        raw = _read_cas_object(self.root, ref[13:], self.limits, cas=self.cas_source)
        if len(raw) != size or digest(raw) != ref[13:]:
            fail('admission CAS bytes differ')
        return raw

    def projection(self, name, h, size):
        if self.check_projections:
            observed = self.spool.execute('SELECT sha,size FROM files WHERE path=?', (name,)).fetchone()
            if observed != (h, size):
                fail('canonical projection differs from accepted CAS prefix')
            self.spool.execute('INSERT INTO roles VALUES(?)', (name,))
        return {'path': name, 'sha256': h, 'byte_count': size}

    def validate(self):
        inherited = self.db.execute('SELECT 1 FROM events WHERE event_type=? LIMIT 1', (RESTORE_EVENT,)).fetchone() is not None
        self.expect({'kind':'boundary','contract_version':'SnapshotAdmission/1.0','through_seq':self.ceiling,
                     'authority':'sealed-sqlite-and-admitted-cas','disposition':'historical-detached','input_replay':'never',
                     'native_continuation_qualified':False,'inherited_receipts':RESTORE_CONTRACT if inherited else 'no-sealed-receipt-interface; acceptance retained as diagnostic interval'})
        for reference in receipt_references(self.db, self.limits):
            self.expect({'kind':'inherited-receipt', **reference})
        for table in STATE_TABLES:
            keys = self.contracts[table][1]
            for row in bounded_rows(self.db, table, self.limits, 'ORDER BY ' + ','.join(map(quote, keys))):
                self.expect({'kind':'state','table':table,'key':{x:row[x] for x in keys},'state':row.get('state'),
                             'row_sha256':digest(canonical_bytes(row)),'disposition':'historical-detached'})
        for table, states in (('attempts', ('leased','running')), ('run_attempts', ('running','waiting','stopping'))):
            for row in bounded_rows(self.db, table, self.limits, 'WHERE state IN (' + ','.join('?' for _ in states) + ') ORDER BY attempt_id', states):
                self.attempt(table, row)
        if next(self.rows, None) is not None:
            fail('extra admission descriptor')
        return self.count

    def attempt(self, table, row):
        provider = table == 'attempts'
        identity = path_name(row['attempt_id'], self.limits)
        if '/' in identity:
            fail('attempt path identity invalid')
        subject = 'attempt' if provider else 'durable-run-attempt'
        owner_key = 'invocation_id' if provider else 'run_id'
        owner = row[owner_key]
        membership_kind = 'attempt.journal' if provider else 'durable-run-attempt.process-bound'
        records = self.events(subject, identity, membership_kind)
        first = next(records, None)
        if first is None or next(records, None) is not None:
            fail('exactly one initial membership required')
        seq, membership = first
        base = 'recovery-journals/' + ('provider/' if provider else 'durable/') + identity
        if provider:
            if membership.get('evidence_contract') != 'lattice-provider-evidence/1' or membership.get('invocation_id') != owner:
                fail('provider membership contract/owner differs')
            journal = membership.get('journal_id')
            if not isinstance(journal, str) or Path(membership.get('path','')).name != journal:
                fail('provider journal identity differs')
            files, channels = membership.get('files'), membership.get('channels')
            required = {'request.json','start.json','checkpoint.json','prompt.txt'}
            optional = {'provider-prompt.txt','system-prompt.txt'}
            absent = membership.get('optional_absences')
            if not isinstance(files, dict) or not required <= files.keys() or not files.keys() <= required | optional or not isinstance(absent, list) or len(absent) != len(set(absent)) or set(absent) != optional - files.keys() or membership.get('request_ref') != files['request.json'].get('ref'):
                fail('provider controls incomplete')
            if not isinstance(channels, dict) or not {'stdout','stderr'} <= channels.keys():
                fail('provider declared channels incomplete')
            for channel, declaration in channels.items():
                role = 'transport-input' if channel == 'stdin' else 'diagnostic' if channel == 'stderr' else 'provider-output'
                if channel not in ('stdout','stderr','stdin') and not channel.startswith('sidecar:'):
                    fail('provider channel unsupported')
                if declaration.get('stream_id') != journal + ':' + channel or declaration.get('role') != role or declaration.get('parser') not in ('opaque','provider-jsonl'):
                    fail('provider channel declaration identity differs')
                if channel == 'stdin' and (declaration.get('replay'), declaration.get('delivery')) != ('never','unresolved'):
                    fail('input replay/delivery declaration differs')
                if channel.startswith('sidecar:') and declaration.get('continuity') != 'observed-prefix':
                    fail('sidecar declaration continuity differs')
            contract = 'lattice-provider-evidence/1'
            for kind in ('attempt.chunk','attempt.input-admitted'):
                for _, receipt in self.events(subject, identity, kind):
                    channel = receipt.get('channel')
                    if channel not in channels or (kind == 'attempt.input-admitted') != (channel == 'stdin'):
                        fail('admission for undeclared/wrong-role channel')
        else:
            controls = membership.get('controls')
            if not isinstance(controls, list) or len(controls) != 4 or {x.get('name') for x in controls} != {'launch.json','unit-plan.json','target-environment.json','process.json'}:
                fail('durable controls incomplete')
            files = {x['name']:x for x in controls}
            process = membership.get('process_identity', {})
            if membership.get('run_id') != owner or process.get('run_id') != owner or process.get('attempt_id') != identity or process.get('contract_version') != 'RunProcessIdentity/2.0' or strict_json_loads(row['process_identity_json']) != process:
                fail('durable process identity differs')
            if any(x.get('path') != str(Path(process['record_path']).parent / name) for name,x in files.items()):
                fail('durable control provenance differs')
            channels = {x:{'role':'worker-events' if x == 'worker' else 'diagnostic','parser':'worker-jsonl' if x == 'worker' else 'opaque'} for x in ('stdout','stderr','worker')}
            contract = 'RunWorkerAdmission/1.0+RunStreamAdmission/1.0'
        self.expect({'kind':'attempt','table':table,'id':identity,owner_key:owner,'state':row['state'],'membership_seq':seq,
                     'through_seq':self.ceiling,'admission_contract':contract,'membership':membership,'disposition':'historical-detached'})
        values = {}
        for name in sorted(files):
            raw = self.cas(files[name], 'ref' if provider else 'content_ref')
            if name.endswith('.json'):
                values[name] = strict_json_loads(raw)
            self.expect({'kind':'control','table':table,'id':identity,'name':name,'projection':self.projection(base+'/'+name, digest(raw), len(raw))})
        if provider:
            request, start, checkpoint = (values[x] for x in ('request.json','start.json','checkpoint.json'))
            if request.get('invocation_id') != journal or start.get('invocation_id') != journal or checkpoint.get('run_id') != journal or checkpoint.get('request_sha256') != files['request.json']['sha256'] or request.get('metadata',{}).get('evidence_channels') != channels:
                fail('provider immutable controls disagree')
            for field,name in (('prompt','prompt.txt'),('provider_prompt','provider-prompt.txt'),('system_prompt','system-prompt.txt')):
                item = files.get(name)
                if request.get(field) != (name if item else None) or request.get(field+'_sha256') != (item['sha256'] if item else None):
                    fail('provider prompt binding differs')
        else:
            if values['process.json'] != process or files['target-environment.json']['content_ref'] != 'lattice:blob/' + process['target_environment_sha256']:
                fail('durable process control/environment differs')
            expected_launch = {'contract_version':'LocalRunLaunchReceipt/1.0','run_id':owner,'attempt_id':identity,
                               'attempt_number':row['attempt_number'],'started_at':row['started_at'],
                               'binding':strict_json_loads(row['executor_binding_json']),
                               'checkpoint_artifact_id':row['checkpoint_artifact_id']}
            if values['launch.json'] != expected_launch:
                fail('launch control disagrees with admitted attempt')
            for name in ('launch.json','unit-plan.json'):
                if values[name].get('run_id') != owner or values[name].get('attempt_id') != identity:
                    fail('durable launch/plan owner differs')
        prefixes = {}
        worker_count, terminal = 0, None
        for channel in sorted(channels):
            declaration = channels[channel]
            kind = ('attempt.input-admitted' if channel == 'stdin' else 'attempt.chunk') if provider else 'durable-run-attempt.' + ('worker-admitted' if channel == 'worker' else channel + '-admitted')
            h, offset, sequence, raw_end, source_identity, terminal = hashlib.sha256(), 0, 0, 0, None, None
            for event_seq, receipt in self.events(subject, identity, kind):
                if provider and receipt.get('channel') != channel:
                    continue
                if event_seq <= seq:
                    fail('admission precedes membership')
                raw = self.cas(receipt)
                if provider:
                    if receipt.get('sha256') != digest(raw) or receipt.get('invocation_id') != owner or any(receipt.get(x) != declaration[x] for x in ('stream_id','role','parser')):
                        fail('provider receipt owner/stream differs')
                    if channel == 'stdin' and any(receipt.get(k) != v for k,v in {'acceptance':'local-attempted-delivery','delivery':'unresolved','replay':'never'}.items()):
                        fail('provider input replay/delivery differs')
                    if declaration.get('continuity') == 'observed-prefix':
                        source = receipt.get('source')
                        if not isinstance(source, dict) or set(source) != {'device','inode'} or any(type(x) is not int or x < 0 for x in source.values()) or (source_identity is not None and source_identity != source):
                            fail('sidecar source identity continuity differs')
                        source_identity = source
                elif receipt.get('attempt_id') != identity or receipt.get('contract_version') != ('RunWorkerAdmission/1.0' if channel == 'worker' else 'RunStreamAdmission/1.0'):
                    fail('durable receipt contract/owner differs')
                if not provider and channel == 'worker':
                    sequence += 1
                    if not 1 < len(raw) <= MAX_WORKER_EVENT_BYTES + 1 or not raw.endswith(b'\n'):
                        fail('worker frame body/LF bound differs')
                    if type(receipt.get('worker_sequence')) is not int or receipt['worker_sequence'] != sequence or type(receipt.get('raw_offset')) is not int or receipt['raw_offset'] < raw_end or terminal is not None:
                        fail('worker sequence/raw-offset continuity differs')
                    body = strict_json_loads(raw[:-1])
                    if canonical_bytes(body) != raw[:-1]:
                        fail('worker frame noncanonical')
                    WORKER_EVENT_ADAPTER.validate_python(body)
                    if body['sequence'] != sequence or body['event_type'] != receipt.get('event_type'):
                        fail('worker frame identity differs')
                    raw_end = receipt['raw_offset'] + len(raw)
                    if body['event_type'] in ('run_completed','run_failed'):
                        terminal = {'content_ref':receipt['content_ref'],'event_type':body['event_type']}
                elif type(receipt.get('offset')) is not int or receipt['offset'] != offset:
                    fail('accepted prefix gap/overlap')
                elif not provider and (receipt.get('channel') != channel or not 0 < len(raw) <= 65536):
                    fail('durable stream contract differs')
                check_resources()
                h.update(raw)
                self.expect({'kind':'chunk','table':table,'id':identity,'channel':channel,'event_seq':event_seq,'offset':offset,'receipt':receipt})
                offset += len(raw)
            projection = self.projection(base + '/channels/' + digest(channel.encode()) + '.log', h.hexdigest(), offset)
            self.expect({'kind':'channel','table':table,'id':identity,'channel':channel,'declaration':declaration,'admitted_bytes':offset,
                         'worker_sequence':sequence,'source_identity':source_identity,'raw_end':raw_end if channel == 'worker' else None,
                         'terminal_event':terminal,'projection':projection})
            prefixes[channel] = offset
            if channel == 'worker':
                worker_count = sequence
        self.expect({'kind':'attempt-boundary','table':table,'id':identity,'through_seq':self.ceiling,'stream_prefixes':prefixes,
                     'worker_event_count':worker_count,'terminal_event_ref':terminal['content_ref'] if terminal else None,
                     'terminal_event_type':terminal['event_type'] if terminal else None,'input_replay':'never',
                     'native_continuation_qualified':False,'disposition':'historical-detached'})


RESTORE_CONTRACT = 'HistoricalRestore/1.0'
RESTORE_EVENT = 'snapshot.historical-restore'
RESTORE_SOURCES = ('manifest', 'database', 'admissions', 'executions', 'ancestors')


def receipt_references(db, limits):
    """Read authority from exact event envelopes, never acceptance filenames."""
    for event in bounded_rows(db, 'events', limits, 'WHERE event_type=? ORDER BY seq', (RESTORE_EVENT,)):
        publication = strict_json_loads(event['payload_json'])
        raw = canonical_bytes(publication)
        if (not isinstance(publication, dict) or set(publication) != {'contract_version','artifact_id','content_ref','byte_count'}
                or publication['contract_version'] != RESTORE_CONTRACT or event['project_id'] is not None
                or event['subject_type'] != 'historical-restore' or event['subject_id'] != publication['artifact_id']
                or raw != event['payload_json'].encode() or digest(raw) != event['payload_sha256']):
            fail('historical receipt event envelope differs')
        yield {**publication, 'event_seq': event['seq']}


@dataclass(frozen=True)
class ObservedRecoveryCAS:
    """Two different inputs to native semantics over one immutable archive.

    observed_identity(digest) returns (SHA-256, byte count) from the caller's
    completed batched byte audit. borrow(digest) opens a context with one
    actual local file for structured interpretation or ancestral SQLite.
    The caller owns archive binding, validation of completed unit evidence
    and local capacity. Neither callback is a substitute for the other.
    """
    observed_identity: Callable[[str], tuple[str, int] | None]
    borrow: Callable[[str], AbstractContextManager[Path]]


def _cas_identity(root, sha, *, cas=None):
    if cas is None:
        return file_identity(root / 'blobs' / sha[:2] / sha)
    identity = cas.observed_identity(sha)
    if (not isinstance(identity, tuple) or len(identity) != 2 or identity[0] != sha
            or type(identity[1]) is not int or identity[1] < 0):
        fail('required CAS missing from completed byte evidence: ' + sha)
    return identity


@contextmanager
def _borrow_cas(root, sha, *, cas=None):
    if cas is None:
        yield root / 'blobs' / sha[:2] / sha
    else:
        with cas.borrow(sha) as path:
            path = Path(path)
            if not path.is_absolute() or path.resolve() != path:
                fail('borrowed historical CAS path redirected')
            yield path


def _read_cas_object(root, sha, limits, *, cas=None):
    if cas is not None and _cas_identity(root, sha, cas=cas)[1] > limits.document_bytes:
        fail('document resource limit exceeded')
    with _borrow_cas(root, sha, cas=cas) as path:
        return document(path, limits)


def _cas_descriptor(descriptor):
    ref, size = descriptor.get('content_ref'), descriptor.get('byte_count')
    if not isinstance(ref, str) or not ref.startswith('lattice:blob/') or not SHA.fullmatch(ref[13:]) or type(size) is not int or size < 0:
        fail('historical receipt CAS descriptor malformed')
    return ref[13:], size


def _check_receipt_member(root, descriptor, *, cas=None):
    sha, size = _cas_descriptor(descriptor)
    if cas is None and ((root/'blobs').is_symlink() or (root/'blobs'/sha[:2]).is_symlink()):
        fail('historical receipt CAS directory redirected')
    if _cas_identity(root, sha, cas=cas) != (sha, size):
        fail('historical receipt CAS bytes differ')
    return sha, size


@contextmanager
def _receipt_member(root, descriptor, *, cas=None):
    sha, size = _check_receipt_member(root, descriptor, cas=cas)
    with _borrow_cas(root, sha, cas=cas) as path:
        if cas is not None and (path.stat().st_size != size or file_identity(path) != (sha, size)):
            fail('borrowed historical receipt CAS bytes differ')
        yield path


def cas_document(root, descriptor, limits, *, cas=None):
    if _cas_descriptor(descriptor)[1] > limits.document_bytes:
        fail('document resource limit exceeded')
    with _receipt_member(root, descriptor, cas=cas) as path:
        raw = document(path, limits)
    value = strict_json_loads(raw)
    if not isinstance(value, dict) or canonical_bytes(value) != raw:
        fail('historical receipt canonical document differs')
    return value


def receipt_body(root, reference, limits, *, cas=None):
    body = cas_document(root, reference, limits, cas=cas)
    envelope = body.get('generated_object', {})
    validate_generated_object_envelope(envelope)
    if (set(body) != {'contract_version','generated_object','snapshot_artifact_id','sources','through_seq','policy','aliases','proof_limit'}
            or body['contract_version'] != RESTORE_CONTRACT or envelope['artifact_id'] != reference['artifact_id']
            or envelope['role'] != 'canonical' or envelope['kind'] != 'lattice-historical-restore'
            or envelope['schema'] != {'name':'lattice-historical-restore','version':1}
            or envelope['subject'] != 'lattice:historical-execution-boundary' or envelope['producer']['name'] != 'lattice'
            or body['policy'] != 'detached-history-explicit-continuation-only'
            or type(body['through_seq']) is not int or body['through_seq'] < 0):
        fail('historical receipt body contract differs')
    sources = body['sources']
    if not isinstance(sources, dict) or set(sources) != set(RESTORE_SOURCES):
        fail('historical receipt source membership differs')
    for name, source in sources.items():
        if not isinstance(source, dict) or set(source) != {'content_ref','byte_count'} | ({'item_count'} if name in ('admissions','executions','ancestors') else set()):
            fail('historical receipt source descriptor differs')
        if 'item_count' in source and (type(source['item_count']) is not int or source['item_count'] < 0):
            fail('historical receipt source count differs')
        _check_receipt_member(root, source, cas=cas)
    expected = [{'ref':sources[n]['content_ref'],'revision':None,'sha256':sources[n]['content_ref'][13:]} for n in RESTORE_SOURCES]
    if envelope['sources'] != expected:
        fail('historical receipt generated source order/binding differs')
    aliases = body['aliases']
    if not isinstance(aliases, dict) or set(aliases) != {'original_data_root','original_snapshot'} or not isinstance(aliases['original_snapshot'],str):
        fail('historical receipt alias contract differs')
    return body


def receipt_stream(root, source, name, limits, manifest=None, *, cas=None):
    descriptor = {'path':name,'encoding':'canonical-jsonl-v1','sha256':source['content_ref'][13:],
                  'byte_count':source['byte_count'],'item_count':source['item_count']}
    if manifest is not None and manifest['streams'].get(name) != descriptor:
        fail('historical receipt manifest stream binding differs')
    with _receipt_member(root, source, cas=cas) as path:
        yield from stream_rows(root, name, descriptor, limits, source_path=path)


def receipt_manifest(root, body, limits, *, cas=None):
    sources = body['sources']
    manifest = cas_document(root, sources['manifest'], limits, cas=cas)
    envelope = manifest['generated_object']
    validate_generated_object_envelope(envelope)
    if (manifest.get('contract_version') != 'LatticeBackup/5.0' or manifest.get('schema_version') not in SUPPORTED_SCHEMAS
            or envelope['artifact_id'] != body['snapshot_artifact_id'] or envelope['role'] != 'snapshot'
            or envelope['kind'] != 'lattice-backup' or envelope['schema'] != {'name':'lattice-backup','version':5}
            or envelope['subject'] != 'lattice:canonical-runtime-state'):
        fail('historical receipt snapshot identity/schema differs')
    database, binding = manifest['database'], manifest['generation_binding']
    if (database.get('path') != 'lattice.sqlite3' or database.get('encoding') != 'sqlite3'
            or (database.get('sha256'),database.get('byte_count')) != (sources['database']['content_ref'][13:],sources['database']['byte_count'])
            or body['aliases']['original_data_root'] != binding.get('source')):
        fail('historical receipt source database/provenance differs')
    expected = [{'ref':'snapshot:lattice.sqlite3','revision':None,'sha256':database['sha256']},
                {'ref':'snapshot:inventory.jsonl','revision':None,'sha256':manifest['inventory']['sha256']},
                {'ref':'lattice:online-producer','revision':binding['producer_sha256'],'sha256':None},
                {'ref':'lattice:online-config','revision':None,'sha256':digest(canonical_bytes(binding))}]
    capture = manifest['capture']
    capture_clock(capture)
    if envelope['sources'] != expected or capture.get('admission_contract') != 'SnapshotAdmission/1.0' or capture.get('semantics') != 'sealed-sqlite-and-interval-retention' or any(capture.get(x) is not False for x in ('raw_history_accepted','native_continuation_qualified','concurrent_creations_exhaustive')):
        fail('historical receipt source capture binding differs')
    return manifest


def validation_spool(path, limits):
    db = job_connect(path, spool=True)
    db.execute('PRAGMA cache_size=-2048')
    db.execute('PRAGMA temp_store=FILE')
    db.execute('PRAGMA mmap_size=0')
    db.execute('PRAGMA max_page_count=' + str(max(1, limits.spool_bytes // 4096)))
    return db


def equal_rows(wanted, actual, message):
    sentinel = object()
    for first, second in zip_longest(wanted, actual, fillvalue=sentinel):
        if first != second:
            fail(message)


def _detached_row(source, table, row, observed, timestamp):
    """Independent allowlist for publication-only changes to original rows.

    Timestamp values come from the admitted row images, agree within one
    detachment, and cannot authorize changing any other field.
    """
    result = dict(row)
    def timed(*fields):
        for field in fields:
            value = observed.get(field)
            if not isinstance(value, str) or not re.fullmatch(r'\d{8}T\d{6}',value) or (timestamp[0] is not None and timestamp[0] != value):
                fail('historical detachment timestamp differs')
            timestamp[0] = value
            result[field] = value
    active_attempt = lambda name, key, value, states: source.execute('SELECT 1 FROM ' + name + ' WHERE ' + key + '=? AND state IN (' + ','.join('?' for _ in states) + ') LIMIT 1', (value,*states)).fetchone() is not None
    provider = ('leased','running')
    durable = ('running','waiting','stopping')
    if (table == 'attempts' and row['state'] in provider) or (table == 'run_attempts' and row['state'] in durable):
        result.update(state='orphaned',failure_kind='historical_restore',error_text='Historical snapshot boundary; explicit continuation required')
        timed('completed_at')
    elif table == 'invocations' and active_attempt('attempts','invocation_id',row['invocation_id'],provider):
        result.update(state='interrupted',terminal_kind='historical_restore')
        timed('completed_at')
    elif table in ('leases','native_session_leases') and row['state'] == 'active':
        result['state'] = 'released'
        timed('released_at')
    elif table == 'runs' and active_attempt('run_attempts','run_id',row['run_id'],durable):
        result['state'] = 'stopped'
        timed('updated_at','terminal_at')
    elif table == 'run_units' and row['state'] == 'running' and active_attempt('run_attempts','run_id',row['run_id'],durable):
        blocked = source.execute("SELECT 1 FROM json_each(?) d JOIN run_units prior ON prior.run_id=? AND prior.unit_key=d.value WHERE prior.state<>'completed' LIMIT 1", (row['depends_on_json'],row['run_id'])).fetchone()
        result.update(state='pending' if blocked else 'eligible',active_attempt_id=None,started_at=None)
    elif table == 'conversation_rounds' and row['state'] in ('queued','active'):
        result['state'] = 'needs_attention'
    elif table in ('conversation_imports','workflow_commands') and row['state'] == 'running':
        result.update(state='interrupted',error_text='Historical restore; explicit ' + ('import ' if table == 'conversation_imports' else '') + 'continuation required')
        timed('completed_at')
    return result


class HistoricalReceipts:
    """Disk-backed, finite ledger-ordered ancestry; no recursive Python walk."""
    def __init__(self, current, root, spool, temporary, limits, *, cas=None):
        self.current, self.root, self.spool, self.temporary, self.limits = current, root, spool, Path(temporary), limits
        spool.execute('CREATE TABLE receipts(id TEXT PRIMARY KEY,reference BLOB,event_seq INTEGER UNIQUE,done INTEGER DEFAULT 0)')
        self.latest = None
        self.cas = cas

    def register(self, db, *, ceiling=None):
        last = None
        for reference in receipt_references(db, self.limits):
            if ceiling is not None and reference['event_seq'] >= ceiling:
                fail('historical ancestry cycle/nondecreasing event path')
            encoded = canonical_bytes(reference)
            prior = self.spool.execute('SELECT reference FROM receipts WHERE id=?',(reference['artifact_id'],)).fetchone()
            if prior is not None and prior != (encoded,):
                fail('historical ancestry duplicate/rebound artifact path')
            self.spool.execute('INSERT OR IGNORE INTO receipts(id,reference,event_seq) VALUES(?,?,?)',(reference['artifact_id'],encoded,reference['event_seq']))
            last = reference
        return last

    def publication(self, source, contracts, reference):
        """Reconstruct the destination frontier at this receipt's event marker.

        The supplied generation's chain has already been independently checked.
        Source event/change/chain prefixes must be exact; only the admitted
        detachment updates may occur between source and publication.
        """
        limits, current, spool = self.limits, self.current, self.spool
        source_version, current_version = supported_schema(source), supported_schema(current)
        if current_version < source_version:
            fail('historical schema downgrade unsupported')
        equal_rows(bounded_rows(source,'schema_migrations',limits,'ORDER BY version'),
                   bounded_rows(current,'schema_migrations',limits,'WHERE version<=? ORDER BY version',(source_version,)),
                   'historical original migration identity differs')
        for table in ('events','ledger_changes','append_integrity'):
            maximum = source.execute('SELECT coalesce(max(seq),0) FROM ' + table).fetchone()[0]
            equal_rows(bounded_rows(source,table,limits,'ORDER BY seq'),
                       bounded_rows(current,table,limits,'WHERE seq<=? ORDER BY seq',(maximum,)),
                       'historical original immutable prefix differs: ' + table)
        marker = current.execute("SELECT seq FROM append_integrity WHERE stream='event' AND source_seq=?", (reference['event_seq'],)).fetchone()
        if marker is None:
            fail('historical publication marker missing')
        spool.execute('DROP TABLE IF EXISTS publication')
        spool.execute('CREATE TABLE publication(tbl TEXT,key BLOB,row BLOB,deleted INTEGER,PRIMARY KEY(tbl,key))')
        for row in bounded_rows(current,'ledger_changes',limits,"WHERE seq IN (SELECT source_seq FROM append_integrity WHERE stream='ledger-change' AND seq<?) ORDER BY seq",marker):
            spool.execute('INSERT OR REPLACE INTO publication VALUES(?,?,?,?)', (row['table_name'],canonical_bytes(strict_json_loads(row['primary_key_json'])),canonical_bytes(strict_json_loads(row['row_json'])) if row['row_json'] is not None else b'null',int(row['operation']=='delete')))
        timestamp = [None]
        for table, (_,keys) in contracts.items():
            if table in ('events','ledger_changes','append_integrity','schema_migrations'):
                continue
            count = 0
            for original in bounded_rows(source,table,limits):
                count += 1
                key = canonical_bytes({k:original[k] for k in keys})
                found = spool.execute('SELECT row,deleted FROM publication WHERE tbl=? AND key=?',(table,key)).fetchone()
                if found is None or found[1]:
                    fail('historical original row identity missing: ' + table)
                observed = strict_json_loads(found[0])
                expected = _detached_row(source,table,original,observed,timestamp)
                if observed != expected:
                    fail('historical detachment changes original row: ' + table)
                # Historical attempts never become dispatchable again. Exact
                # requests, corrections and completed work survive later captures.
                where = 'WHERE ' + ' AND '.join(quote(k)+'=?' for k in keys)
                live = next(bounded_rows(current,table,limits,where,tuple(original[k] for k in keys)),None)
                if live is None:
                    fail('historical captured row disappeared: ' + table)
                if table in ('attempts','run_attempts') and live['state'] != expected['state']:
                    fail('historical original attempt reactivated')
                protected = ('request_json','request_sha256') if table == 'conversation_rounds' else ()
                if table == 'conversation_steering':
                    protected = ('steering_id','conversation_id','target_round_id','ordinal','content','created_at')
                if table == 'conversation_checkpoints' or (table in ('run_units','conversation_rounds') and original.get('state') == 'completed'):
                    protected = tuple(original)
                if any(live[k] != original[k] for k in protected):
                    fail('historical pending/completed record changed: ' + table)
            if count != spool.execute('SELECT count(*) FROM publication WHERE tbl=? AND deleted=0',(table,)).fetchone()[0]:
                fail('historical publication added/deleted original rows: ' + table)

    def validate(self):
        self.latest = self.register(self.current)
        count, binding, latest_body = 0, hashlib.sha256(), None
        while item := self.spool.execute('SELECT id,reference FROM receipts WHERE done=0 ORDER BY event_seq LIMIT 1').fetchone():
            reference = strict_json_loads(item[1])
            body = receipt_body(self.root, reference, self.limits, cas=self.cas)
            manifest = receipt_manifest(self.root, body, self.limits, cas=self.cas)
            sources = body['sources']
            # A source SQLite image is immutable only after byte admission from
            # the exact receipt descriptor; live destinations use caller-owned
            # read transactions instead.
            with (
                _receipt_member(self.root, sources['database'], cas=self.cas) as database,
                closing(job_connect(database.as_uri()+'?mode=ro&immutable=1', uri=True)) as source,
                closing(validation_spool(self.temporary/'receipt.sqlite3', self.limits)) as local,
            ):
                for name in ('latest','seen','refs'):
                    local.execute('DROP TABLE IF EXISTS ' + name)
                source.execute('PRAGMA cache_size=-2048')
                source.execute('PRAGMA mmap_size=0')
                contracts,_ = schema_and_ledger(source,local,manifest,self.limits)
                ceiling = source.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0]
                if body['through_seq'] != ceiling or reference['event_seq'] != ceiling + 1:
                    fail('historical finite event cursor/publication differs')
                self.register(source,ceiling=reference['event_seq'])
                with closing(receipt_stream(self.root, sources['ancestors'], 'ancestors.jsonl', self.limits, cas=self.cas)) as ancestors:
                    equal_rows(receipt_references(source, self.limits), ancestors, 'historical ancestor order/membership differs')
                required_objects(source, local, self.root, self.limits, membership=False, cas=self.cas)
                # Stream descriptor and original CAS source must bind the same
                # bytes before the independently interpreted rows are consumed.
                for name in ('admissions','executions'):
                    descriptor = manifest['streams'][name+'.jsonl']
                    if (descriptor['sha256'],descriptor['byte_count'],descriptor['item_count']) != (sources[name]['content_ref'][13:],sources[name]['byte_count'],sources[name]['item_count']):
                        fail('historical receipt manifest stream binding differs')
                with _receipt_member(self.root, sources['admissions'], cas=self.cas) as member:
                    admissions = Admissions(source, local, self.root, self.limits, manifest, contracts,
                                            source_path=member, check_projections=False, cas=self.cas)
                    with closing(admissions.rows):
                        admissions.validate()
                local.execute('DROP TABLE IF EXISTS execution_members')
                local.execute('CREATE TABLE execution_members(tbl TEXT,id TEXT,state TEXT,PRIMARY KEY(tbl,id))')
                with closing(receipt_stream(self.root, sources['executions'], 'executions.jsonl', self.limits, manifest, cas=self.cas)) as executions:
                    for row in executions:
                        if set(row) != {'table','id','state','disposition'} or row['disposition'] != 'historical-detached':
                            fail('historical execution source disposition differs')
                        local.execute('INSERT INTO execution_members VALUES(?,?,?)',(row['table'],row['id'],row['state']))
                expected_count = 0
                for table,key in EXECUTION_KEYS.items():
                    for row in bounded_rows(source,table,self.limits):
                        expected_count += 1
                        if local.execute('SELECT state FROM execution_members WHERE tbl=? AND id=?',(table,row[key])).fetchone() != (row['state'],):
                            fail('historical execution source membership differs')
                if expected_count != local.execute('SELECT count(*) FROM execution_members').fetchone()[0]:
                    fail('historical execution source membership differs')
                self.publication(source,contracts,reference)
            self.spool.execute('UPDATE receipts SET done=1 WHERE id=?',(item[0],))
            count += 1
            binding.update(item[1])
            latest_body = body
        return {'receipt_count':count,'receipt_history_sha256':binding.hexdigest(),'latest_receipt':self.latest,
                'latest_source_snapshot_artifact_id':latest_body['snapshot_artifact_id'] if latest_body else None,
                'latest_source_manifest_sha256':latest_body['sources']['manifest']['content_ref'][13:] if latest_body else None,
                'latest_source_clock':capture_clock(manifest['capture']) if latest_body else None,
                'inherited_receipts_verified':True}


def verify_historical_restore(connection: sqlite3.Connection, blobs_root: Path, *, pointer: bytes,
                              limits: ValidationLimits = ValidationLimits(), spool_directory: Path | None = None,
                              cas: ObservedRecoveryCAS | None = None) -> dict:
    """Validate a supplied, pinned destination generation and its CAS receipts.

    Caller owns a consistent read transaction (BEGIN before calling, then
    ROLLBACK/close), and supplies exact acceptance/historical-restore.json bytes.
    Only SELECT/PRAGMA reads touch that connection. No destination path, source
    alias or provider home is opened. This strict publication check accepts the
    receipt's detached generation, not a later explicit continuation generation.
    It does not validate supervisor/Store hook assembly or writable triggers.
    When supplied, cas provides independently observed archived identities and
    scoped actual files instead of a materialized local blobs tree.
    """
    if not connection.in_transaction:
        fail('historical restore requires a caller-pinned read transaction')
    root = Path(blobs_root).absolute().parent
    if Path(blobs_root).name != 'blobs':
        fail('historical restore requires explicit retained blobs root')
    try:
        if len(pointer) > limits.document_bytes:
            fail('historical pointer resource limit')
        value = strict_json_loads(pointer)
        if canonical_bytes(value) != pointer:
            fail('historical pointer is not canonical')
        with recovery_temporary_directory(prefix='lattice-independent-restore-',dir=spool_directory) as temporary, closing(validation_spool(Path(temporary)/'spool.sqlite3',limits)) as spool:
            version = supported_schema(connection)
            contracts,counts = schema_and_ledger(connection,spool,{'schema_version':version},limits)
            required_objects(connection,spool,root,limits,membership=False,cas=cas)
            result = HistoricalReceipts(connection,root,spool,temporary,limits,cas=cas).validate()
            if result['latest_receipt'] is None or result['latest_receipt'] != value:
                fail('historical receipt pointer missing/rebound ledger authority')
            # The last admitted event must be this publication; a subsequent
            # explicit continuation needs a separate runtime eligibility check.
            if connection.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0] != value['event_seq']:
                fail('historical restore publication has subsequent admitted work')
            if connection.execute("SELECT source_seq FROM append_integrity ORDER BY seq DESC LIMIT 1").fetchone() != (value['event_seq'],) or connection.execute("SELECT stream FROM append_integrity ORDER BY seq DESC LIMIT 1").fetchone() != ('event',):
                fail('historical restore publication has subsequent ledger changes')
            for table,(_,keys) in contracts.items():
                if table in ('events','ledger_changes','append_integrity','schema_migrations'):
                    continue
                for row in bounded_rows(connection,table,limits):
                    key = canonical_bytes({k:row[k] for k in keys})
                    if spool.execute('SELECT row,deleted FROM publication WHERE tbl=? AND key=?',(table,key)).fetchone() != (canonical_bytes(row),0):
                        fail('historical restore changed after receipt publication: ' + table)
            bound = hashlib.sha256()
            for table in sorted(contracts):
                bound.update(canonical_bytes(table))
                keys = contracts[table][1]
                for row in bounded_rows(connection,table,limits,'ORDER BY ' + ','.join(map(quote,keys))):
                    bound.update(canonical_bytes(row))
            return {**result,'capture_verified':False,'restore_verified':True,'schema_version':version,
                    'destination_rows_sha256':bound.hexdigest(),'pointer_sha256':digest(pointer),'through_seq':value['event_seq'],
                    'event_count':counts['event'],'change_count':counts['ledger-change'],
                    'withdrawn_external_operations':counts['withdrawn_external_operations'],
                    'proof_limits':list(PROOF_LIMITS)}
    except SnapshotValidationError:
        raise
    except (ValueError,TypeError,KeyError,AttributeError,UnicodeError,sqlite3.Error,OSError) as error:
        raise SnapshotValidationError('invalid/resource-limited HistoricalRestore/1.0 input: ' + str(error)) from error


def capture_clock(capture: dict) -> dict:
    """Check the producer's optional UTC pair without interpreting local time.

    UTC text has second precision; epoch retains its original fractional value.
    Consistency does not establish wall-clock accuracy or compute freshness.
    """
    present = 'sealed_epoch' in capture or 'sealed_at_utc' in capture
    epoch, utc = capture.get('sealed_epoch'), capture.get('sealed_at_utc')
    if present:
        if type(epoch) not in (int, float) or not 0 < epoch < float('inf') or not isinstance(utc, str):
            fail('seal epoch/UTC invalid')
        try:
            expected = datetime.fromtimestamp(epoch, timezone.utc).strftime('%Y%m%dT%H%M%SZ+00')
        except (ValueError, OverflowError, OSError) as error:
            raise SnapshotValidationError('seal epoch/UTC invalid') from error
        if utc != expected:
            fail('seal epoch/UTC differs')
    basis = capture.get('sealed_clock_basis')
    return {'sealed_at': capture.get('sealed_at'), 'sealed_epoch': epoch,
            'sealed_at_utc': utc, 'sealed_clock_basis': basis,
            'seal_clock_status': 'epoch-utc-consistent' if present else 'legacy-unknown',
            'age_basis': (basis or 'capture epoch; clock basis unspecified') if present
                         else 'legacy local timestamp; epoch/timezone unknown'}


def verified_repository_baseline(store, snapshot, *, limits: ValidationLimits = ValidationLimits(), recovery=False):
    """Bind inheritance to native roots/intents, never catalog-only assertions.

    Read metadata, not old opaque payload. Native qualified roots retain the
    original readback epochs; a catalog cannot grant or refresh that authority.
    Existing namespace verification owns health, availability and trie checks.
    Recovery may retain health warnings; new inheritance remains fail-closed.
    """
    from .repository_verification import verify_namespace
    from .snapshot_repository import exact_id
    snapshot = exact_id(snapshot)
    body = store.load(snapshot)
    # The catalog is a rebuildable cache. Compare each cached ancestor/root to
    # its exact native bytes before using its qualification or receipt epochs.
    inputs = {'checkpoint': body, 'checkpoint_sha256': digest(canonical_bytes(body)), 'native_snapshot': snapshot, 'recovery': recovery}
    with VerifierWorkspace(store.repo, __file__, inputs, limits.spool_bytes, recovery=recovery) as work, \
            observed_catalog(store.db), closing(work.database()) as seen:
        seen.executescript('PRAGMA temp_store=FILE; PRAGMA cache_size=-2048; PRAGMA mmap_size=0;')
        seen.execute('PRAGMA max_page_count='+str(max(1,limits.spool_bytes//4096)))
        seen.executescript('CREATE TABLE roots(id TEXT PRIMARY KEY); CREATE TABLE batches(id TEXT PRIMARY KEY,intent TEXT,epoch REAL);')
        current = snapshot
        while current is not None:
            store.repo.check()
            try:
                seen.execute('INSERT INTO roots VALUES(?)',(current,))
            except sqlite3.IntegrityError as error:
                raise SnapshotValidationError('inherited native ancestry cycle') from error
            cached = body if current == snapshot else strict_json_loads(
                store.db.execute('SELECT raw FROM roots WHERE snapshot=?',(current,)).fetchone()[0])
            raw = document(store.repo.dump(current,'checkpoint.json',max_bytes=limits.document_bytes),limits)
            if canonical_bytes(cached) != raw:
                fail('inherited cached root differs from exact native checkpoint')
            root_intent = strict_json_loads(document(store.repo.dump(current,'batch.json',max_bytes=limits.document_bytes),limits))
            if (root_intent.get('contract_version') != 'LatticeRepositoryBatch/1.0'
                    or root_intent.get('repository_id') != store.repo.repository_id
                    or root_intent.get('purpose') != 'data'
                    or root_intent.get('files') != {'checkpoint.json':{'sha256':digest(raw),'byte_count':len(raw)}}):
                fail('inherited native root admission differs')
            for receipt in cached['batches']:
                native = exact_id(receipt['snapshot'])
                if receipt['repository_id'] != store.repo.repository_id:
                    fail('inherited admission repository differs')
                binding = (receipt['intent_sha256'],receipt['verified_epoch'])
                prior = seen.execute('SELECT intent,epoch FROM batches WHERE id=?',(native,)).fetchone()
                if prior is not None:
                    if prior != binding:
                        fail('inherited admission identity/epoch conflicts')
                    continue
                intent_raw = document(store.repo.dump(native,'batch.json',max_bytes=limits.document_bytes),limits)
                intent = strict_json_loads(intent_raw)
                if (canonical_bytes(intent) != intent_raw or digest(intent_raw) != binding[0]
                        or intent.get('contract_version') != 'LatticeRepositoryBatch/1.0'
                        or intent.get('repository_id') != store.repo.repository_id or intent.get('purpose') != 'data'):
                    fail('inherited native batch intent differs')
                if store.db.execute('SELECT count(*) FROM locations WHERE snapshot=?',(native,)).fetchone()[0] != len(intent['files']):
                    fail('inherited catalog/native admission membership differs')
                for member, item in intent['files'].items():
                    observed = store.db.execute('SELECT digest,size,verified FROM locations WHERE snapshot=? AND member=?',(native,member)).fetchone()
                    if observed != (item['sha256'],item['byte_count'],binding[1]):
                        fail('inherited catalog/native member binding differs')
                seen.execute('INSERT INTO batches VALUES(?,?,?)',(native,*binding))
            current = cached['parent']
        semantic = body.get('semantic_qualification')
        if not semantic or semantic.get('contract_version') != 'LatticeRepositorySemantics/1.0':
            fail('inherited baseline lacks independent semantic qualification')
        unsigned = {**body,'semantic_qualification':None}
        if semantic['validation_binding']['checkpoint_sha256'] != digest(canonical_bytes(unsigned)):
            fail('inherited semantic qualification checkpoint binding differs')
        namespace = verify_namespace(store,body,recovery=recovery)
        work.conclude(seen, {'native_snapshot': snapshot, 'baseline': body, 'namespace': namespace}, native_snapshot=snapshot)
    return body


def verify_snapshot_v5(root: Path, *, limits: ValidationLimits = ValidationLimits(), spool_directory: Path | None = None, inherited_cas=None, repository_baseline=None) -> dict:
    """Validate a frozen Backup/5 capture; return ordinary data, never an attestation.

    No source writes (including SQLite sidecars). The plain database must be a
    standalone capture image, bound by the inventory before immutable SQLite
    access. Legacy Backup/1–4 entrypoints are untouched. HistoricalRestore/1.0
    inheritance is validated from admitted events and retained CAS; acceptance
    files remain diagnostic interval observations for capture claims.

    A sparse repository consumer may supply externally qualified inherited CAS
    membership (path -> digest, length, mode) and (Checkpoints, exact root).
    The verifier independently binds every certificate to that qualified root.
    It cannot qualify mutable files or replace bytes needed for interpretation.
    Opaque inherited payload retains its prior verification age, not a new read.
    """
    root = Path(root)
    if root.is_symlink() or not root.is_dir():
        fail('snapshot root redirected/missing')
    root = root.resolve(strict=True)
    try:
        raw = document(root/'snapshot.json', limits)
        manifest = strict_json_loads(raw)
        if canonical_bytes(manifest) != raw or manifest.get('contract_version') != 'LatticeBackup/5.0':
            fail('canonical Backup/5 manifest required')
        envelope = manifest['generated_object']
        validate_generated_object_envelope(envelope)
        if (envelope['role'], envelope['kind'], envelope['schema'], envelope['subject'], envelope['producer']['name']) != ('snapshot','lattice-backup',{'name':'lattice-backup','version':5},'lattice:canonical-runtime-state','lattice'):
            fail('generated-object contract differs')
        binding = manifest['generation_binding']
        database = manifest['database']
        if database.get('path') != 'lattice.sqlite3' or database.get('encoding') != 'sqlite3':
            fail('standalone SQLite image required')
        expected_sources = [{'ref':'snapshot:lattice.sqlite3','revision':None,'sha256':database['sha256']},
                            {'ref':'snapshot:inventory.jsonl','revision':None,'sha256':manifest['inventory']['sha256']},
                            {'ref':'lattice:online-producer','revision':binding['producer_sha256'],'sha256':None},
                            {'ref':'lattice:online-config','revision':None,'sha256':digest(canonical_bytes(binding))}]
        if envelope['sources'] != expected_sources:
            fail('generated-object source binding differs')
        capture = manifest['capture']
        clock = capture_clock(capture)
        if capture.get('semantics') != 'sealed-sqlite-and-interval-retention' or any(capture.get(x) is not False for x in ('raw_history_accepted','native_continuation_qualified','concurrent_creations_exhaustive')):
            fail('raw interval cannot qualify accepted history')
        streams = manifest['streams']
        has_admissions = 'admissions.jsonl' in streams
        if set(streams) != {'recovery.jsonl','retained.jsonl','executions.jsonl'} | ({'admissions.jsonl'} if has_admissions else set()):
            fail('membership stream set differs')
        with recovery_temporary_directory(prefix='lattice-independent-v5-', dir=spool_directory) as temporary, closing(job_connect(Path(temporary)/'spool.sqlite3', spool=True)) as spool:
            spool.execute('PRAGMA cache_size=-2048')
            spool.execute('PRAGMA temp_store=FILE')
            spool.execute('PRAGMA temp.cache_size=-2048')
            spool.execute('PRAGMA mmap_size=0')
            spool.execute('PRAGMA max_page_count=' + str(max(1, limits.spool_bytes // 4096)))
            spool.executescript('''CREATE TABLE files(path TEXT PRIMARY KEY,sha TEXT,size INTEGER,mode INTEGER);
                                  CREATE TABLE declared(path TEXT PRIMARY KEY,sha TEXT,size INTEGER,mode INTEGER);
                                  CREATE TABLE queue(id INTEGER PRIMARY KEY,path TEXT);
                                  CREATE TABLE roles(path TEXT PRIMARY KEY);
                                  CREATE TABLE recovery(digest TEXT PRIMARY KEY);
                                  CREATE TABLE executions(tbl TEXT,id TEXT,state TEXT,PRIMARY KEY(tbl,id));''')
            spool.execute("INSERT INTO queue(path) VALUES('')")
            while item := spool.execute('SELECT id,path FROM queue ORDER BY id LIMIT 1').fetchone():
                with os.scandir(root/item[1]) as children:
                    for child in children:
                        name = path_name((item[1]+'/' if item[1] else '') + child.name, limits)
                        info = child.stat(follow_symlinks=False)
                        if stat.S_ISDIR(info.st_mode):
                            spool.execute('INSERT INTO queue(path) VALUES(?)', (name,))
                        elif stat.S_ISREG(info.st_mode):
                            if name in ('snapshot.json','inventory.jsonl'):
                                continue
                            h,size = file_identity(root/name)
                            if name.startswith('blobs/'):
                                parts = name.split('/')
                                if len(parts) != 3 or not SHA.fullmatch(parts[2]) or parts[1] != parts[2][:2] or h != parts[2]:
                                    fail('retained CAS address differs')
                            spool.execute('INSERT INTO files VALUES(?,?,?,?)', (name,h,size,stat.S_IMODE(info.st_mode)))
                        else:
                            fail('snapshot symlink/unsupported object')
                spool.execute('DELETE FROM queue WHERE id=?', (item[0],))
            if inherited_cas is not None:
                if repository_baseline is None:
                    fail('independent repository baseline required for inherited CAS')
                store, native_root = repository_baseline
                baseline = verified_repository_baseline(store,native_root,limits=limits)
                semantic = baseline.get('semantic_qualification')
                if not semantic or semantic.get('contract_version') != 'LatticeRepositorySemantics/1.0':
                    fail('inherited baseline lacks independent semantic qualification')
                metadata = {}
                for name in ('snapshot.json', 'inventory.jsonl'):
                    entry = store.lookup(baseline['namespace'], name)
                    if entry is None:
                        fail('inherited baseline metadata missing')
                    path = store.repo.dump(entry['snapshot'],entry['member'],max_bytes=entry['byte_count']+1)
                    if file_identity(path) != (entry['sha256'],entry['byte_count']):
                        fail('inherited baseline metadata identity differs')
                    metadata[name] = path
                baseline_raw = document(metadata['snapshot.json'],limits)
                if digest(baseline_raw) != semantic['source_conclusion']['manifest_sha256']:
                    fail('inherited baseline semantic manifest differs')
                baseline_manifest = strict_json_loads(baseline_raw)
                spool.execute('CREATE TABLE inherited(path TEXT PRIMARY KEY,sha TEXT,size INTEGER,mode INTEGER)')
                for row in stream_rows(root,'inventory.jsonl',baseline_manifest['inventory'],limits,source_path=metadata['inventory.jsonl']):
                    spool.execute('INSERT INTO inherited VALUES(?,?,?,?)',(row['path'],row['sha256'],row['byte_count'],row['mode']))
                for name, (h, size, mode) in inherited_cas.items():
                    parts = path_name(name, limits).split('/')
                    if (len(parts) != 3 or parts[0] != 'blobs' or not SHA.fullmatch(parts[2])
                            or parts[1] != parts[2][:2] or h != parts[2] or type(size) is not int or size < 0
                            or type(mode) is not int or not 0 <= mode <= 0o7777):
                        fail('invalid inherited immutable CAS membership')
                    entry = store.lookup(baseline['namespace'],name)
                    bound = spool.execute('SELECT sha,size,mode FROM inherited WHERE path=?',(name,)).fetchone()
                    if bound != (h,size,mode) or entry is None or (entry['sha256'],entry['byte_count']) != (h,size):
                        fail('inherited CAS certificate differs from independent baseline')
                    observed = spool.execute('SELECT sha,size,mode FROM files WHERE path=?', (name,)).fetchone()
                    if observed is not None and observed != (h, size, mode):
                        fail('local/inherited CAS identity differs')
                    spool.execute('INSERT OR IGNORE INTO files VALUES(?,?,?,?)', (name,h,size,mode))
            for item in stream_rows(root,'inventory.jsonl',manifest['inventory'],limits):
                if set(item) != {'path','sha256','byte_count','mode'} or not isinstance(item['sha256'],str) or not SHA.fullmatch(item['sha256']) or type(item['byte_count']) is not int or item['byte_count'] < 0 or type(item['mode']) is not int or not 0 <= item['mode'] <= 0o7777:
                    fail('inventory row malformed')
                name = path_name(item['path'], limits)
                spool.execute('INSERT INTO declared VALUES(?,?,?,?)', (name,item['sha256'],item['byte_count'],item['mode']))
            if spool.execute('SELECT * FROM files EXCEPT SELECT * FROM declared').fetchone() or spool.execute('SELECT * FROM declared EXCEPT SELECT * FROM files').fetchone():
                fail('inventory membership/content differs')
            if spool.execute("SELECT sha,size FROM files WHERE path='lattice.sqlite3'").fetchone() != (database['sha256'],database['byte_count']):
                fail('sealed database identity differs')
            # No WAL is allowed for this standalone Backup/5 image. In particular,
            # never assert immutable merely because a caller supplies a live path.
            if any((root/('lattice.sqlite3'+suffix)).exists() for suffix in ('-wal','-shm','-journal')):
                fail('sealed Backup/5 image must be standalone')
            for name in ('lattice.sqlite3', *streams):
                spool.execute('INSERT INTO roles VALUES(?)', (name,))
            for row in stream_rows(root,'retained.jsonl',streams['retained.jsonl'],limits):
                name = path_name(row['path'], limits)
                if name.split('/')[0] not in ('acceptance','blobs','model-runs','durable-runs','operator-token') or row.get('role') != 'diagnostic-interval':
                    fail('retained role/path differs')
                if row['kind'] == 'directory':
                    if not (root/name).is_dir():
                        fail('retained directory missing')
                elif row['kind'] == 'file':
                    if spool.execute('SELECT sha,size FROM files WHERE path=?',(name,)).fetchone() != (row['sha256'],row['byte_count']):
                        fail('retained content differs')
                    spool.execute('INSERT INTO roles VALUES(?)',(name,))
                else:
                    fail('retained kind differs')
            for row in stream_rows(root,'recovery.jsonl',streams['recovery.jsonl'],limits):
                if set(row) != {'sha256'} or not isinstance(row['sha256'],str) or not SHA.fullmatch(row['sha256']):
                    fail('recovery row malformed')
                spool.execute('INSERT INTO recovery VALUES(?)',(row['sha256'],))
            for row in stream_rows(root,'executions.jsonl',streams['executions.jsonl'],limits):
                if set(row) != {'table','id','state','disposition'} or row['disposition'] != 'historical-detached':
                    fail('execution disposition differs')
                spool.execute('INSERT INTO executions VALUES(?,?,?)',(row['table'],row['id'],row['state']))
            with closing(job_connect((root/'lattice.sqlite3').as_uri()+'?mode=ro&immutable=1',uri=True)) as sealed:
                sealed.execute('PRAGMA cache_size=-2048')
                sealed.execute('PRAGMA temp_store=FILE')
                sealed.execute('PRAGMA temp.cache_size=-2048')
                sealed.execute('PRAGMA mmap_size=0')
                contracts,counts = schema_and_ledger(sealed,spool,manifest,limits)
                active = {name: sealed.execute('SELECT count(*) FROM ' + table + ' WHERE ' + predicate).fetchone()[0]
                          for name,table,predicate in (
                              ('attempts','attempts',"state IN ('leased','running')"),
                              ('runs','runs',"state IN ('running','waiting','stopping')"),
                              ('commands','workflow_commands',"state='running'"),
                              ('imports','conversation_imports',"state='running'"),
                              ('leases','leases',"state='active'"))}
                if manifest.get('active_work') != active:
                    fail('active-work census differs')
                required_objects(sealed,spool,root,limits)
                count = 0
                for table,key in EXECUTION_KEYS.items():
                    for row in bounded_rows(sealed,table,limits):
                        count += 1
                        if spool.execute('SELECT state FROM executions WHERE tbl=? AND id=?',(table,row[key])).fetchone() != (row['state'],):
                            fail('execution membership differs')
                if count != spool.execute('SELECT count(*) FROM executions').fetchone()[0]:
                    fail('extra execution membership')
                if has_admissions:
                    if capture.get('admission_contract') != 'SnapshotAdmission/1.0':
                        fail('admission contract differs')
                    admission_count = Admissions(sealed,spool,root,limits,manifest,contracts).validate()
                else:
                    if capture.get('admission_contract') is not None or sealed.execute("SELECT 1 FROM attempts WHERE state IN ('leased','running') UNION ALL SELECT 1 FROM run_attempts WHERE state IN ('running','waiting','stopping') LIMIT 1").fetchone():
                        fail('legacy Backup/5 active admission unqualified')
                    admission_count = 0
                if spool.execute('SELECT path FROM files EXCEPT SELECT path FROM roles').fetchone():
                    fail('payload role/projection membership differs')
                inheritance = HistoricalReceipts(sealed,root,spool,temporary,limits).validate()
                return {**inheritance,**clock,'snapshot_artifact_id':envelope['artifact_id'],'manifest_sha256':digest(raw),
                        'database_sha256':database['sha256'],'schema_version':manifest['schema_version'],
                        'event_count':counts['event'],'change_count':counts['ledger-change'],
                        'withdrawn_external_operations':counts['withdrawn_external_operations'],
                        'required_object_count':spool.execute('SELECT count(*) FROM refs').fetchone()[0],
                        'admission_row_count':admission_count,'through_seq':sealed.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0],
                        'capture_verified':True,'restore_verified':False,'proof_limits':list(PROOF_LIMITS),
                        'receipt_extension_inputs':list(RECEIPT_EXTENSION_INPUTS)}
    except SnapshotValidationError:
        raise
    except (ValueError, TypeError, KeyError, AttributeError, UnicodeError, sqlite3.Error, OSError) as error:
        raise SnapshotValidationError('invalid/resource-limited Backup/5 input: ' + str(error)) from error


from .snapshot_index import recovery_temporary_directory
