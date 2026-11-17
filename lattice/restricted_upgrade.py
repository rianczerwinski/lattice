"""Restricted schema-16 transition inside the Store's authorized writer transaction.

This is not a disaster-backup or publication authority. The caller retains the
one-use parent handshake, child writer ownership and enclosing rollback. Unknown
schemas refuse; absent profiles need the exact schema-17 delta grant. Generic
initialization remains a separate route. No historical rehearsal receipt substitutes for current rows.
"""
from contextlib import closing
import json
from itertools import zip_longest
import re
import sqlite3

from .canonical import stamp


_TRIGGERS = tuple('ledger_external_operations_' + op for op in ('insert', 'update', 'delete'))
_DIAGNOSTICS = {'events_no_update', 'events_no_delete', 'ledger_changes_no_update', 'ledger_changes_no_delete'}
_ALIASES = {'loom_replaying': 'lattice_replaying', 'loom_stamp': 'lattice_stamp',
            'loom_integrity_hash': 'lattice_integrity_hash'}


def _tokens(name, sql):
    # Compare fixed declarations, not arbitrary SQL equivalence. Quoted values
    # stay exact except the explicitly classified diagnostic-only arguments.
    tokens = re.findall(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|[A-Za-z_][A-Za-z_0-9]*|[0-9]+|[^\s]", sql)
    tokens = [_ALIASES.get(t, t) for t in tokens]
    # SQLite RENAME quotes this one table name in its stored CREATE statement.
    if tokens[:3] == ['CREATE', 'TABLE', '"external_operations"']:
        tokens[2] = 'external_operations'
    if name in _DIAGNOSTICS:
        for i in range(len(tokens) - 5):
            if tokens[i:i+4] == ['RAISE', '(', 'ABORT', ','] and tokens[i+5] == ')':
                if re.fullmatch(r"'(?:[^']|'')*'", tokens[i+4]):
                    tokens[i+4] = '<diagnostic>'
    return tuple(tokens)


def _schema(conn):
    return {(kind, name, table): _tokens(name, sql) for kind, name, table, sql in conn.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'")}


# Fixed ALTER recipes from Store initialization (28c4515 through 423a860).
# Each table admits its fresh declaration or this complete historical path;
# its ledger triggers must match the same physical column order. Defaults are
# intentional historical insert semantics, not SQL-equivalence normalization.
_HISTORY_ADDITIONS = {
    'context_blocks': ("issuer_kind TEXT NOT NULL DEFAULT 'legacy-unknown'", 'issuer_ref TEXT'),
    'roles': ('workflow_role_key TEXT', 'route_policy_json TEXT NOT NULL DEFAULT \'{"kind":"operator-selectable"}\' CHECK(json_valid(route_policy_json))'),
    'slices': ("scope TEXT NOT NULL DEFAULT 'project'",),
    'attempts': ('runtime_receipt_json TEXT CHECK(runtime_receipt_json IS NULL OR json_valid(runtime_receipt_json))',),
    'workflow_instances': ("selector_json TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(selector_json))",
        'pack_canonical_sha256 TEXT', 'pack_definition_sha256 TEXT',
        'current_blackboard_block_id TEXT REFERENCES context_blocks(block_id)',
        'state_entry_seq INTEGER NOT NULL DEFAULT 0 CHECK(state_entry_seq>=0)'),
    'workflow_transitions': ('pack_canonical_sha256 TEXT',),
    'workflow_commands': ('expected_workflow_revision INTEGER', 'pack_canonical_sha256 TEXT',
        'review_sha256 TEXT', 'review_json TEXT CHECK(review_json IS NULL OR json_valid(review_json))'),
    'workflow_triggers': ('error_text TEXT', 'pack_canonical_sha256 TEXT', 'action_sha256 TEXT',
        'action_json TEXT CHECK(action_json IS NULL OR json_valid(action_json))'),
}


def _historical_declaration(declaration):
    # Remove only named declarations in fixed known tables. Reapply their
    # actual ALTERs below; never derive a reference from the observed database.
    for table, additions in _HISTORY_ADDITIONS.items():
        start = declaration.index('CREATE TABLE IF NOT EXISTS ' + table + '(')
        end = declaration.index(') STRICT;', start) + len(') STRICT;')
        definition = declaration[start:end]
        for addition in additions:
            column = addition.split()[0]
            line = next(line for line in definition.splitlines(keepends=True)
                        if line.startswith('    ' + column + ' '))
            definition = definition.replace(line, '', 1)
        declaration = declaration[:start] + definition + declaration[end:]
    # The actor-binding migration rebuilds these exact bodies via RENAME.
    for table in ('drafts', 'invocations'):
        declaration = declaration.replace('CREATE TABLE IF NOT EXISTS ' + table + '(',
                                          'CREATE TABLE IF NOT EXISTS "' + table + '"(')
    return declaration


def _reference(store, version, *, historical=False):
    from .store import DDL
    with closing(sqlite3.connect(':memory:')) as reference:
        reference.row_factory = sqlite3.Row
        declaration = DDL.replace("'terminal','withdrawn'", "'terminal'") if version == 16 else DDL
        reference.executescript(_historical_declaration(declaration) if historical else declaration)
        if historical:
            for table, additions in _HISTORY_ADDITIONS.items():
                for addition in additions:
                    reference.execute('ALTER TABLE ' + table + ' ADD COLUMN ' + addition)
        store._install_change_triggers(reference)
        schema = _schema(reference)
        triggers = [row[0] for row in reference.execute(
            "SELECT sql FROM sqlite_schema WHERE name IN (?,?,?) ORDER BY name", _TRIGGERS)]
    return schema, triggers



def admitted_reference(store, observed, version=16):
    """Return only source-derived declarations, binding each table to its triggers.

    Tables evolved independently as releases added them. Known fresh/ALTER
    histories may coexist; an unrecognized object or hybrid trigger refuses.
    """
    fresh, _ = _reference(store, version)
    historical, _ = _reference(store, version, historical=True)
    if observed.keys() != fresh.keys():
        raise OSError('restricted migration unsupported predecessor schema/indexes/triggers')
    expected = dict(fresh)
    for table in (*_HISTORY_ADDITIONS, 'drafts', 'invocations'):
        group = [key for key in fresh if key[2] == table]
        for profile in (fresh, historical):
            if all(observed[key] == profile[key] for key in group):
                expected.update((key, profile[key]) for key in group)
                break
        else:
            raise OSError('restricted migration unsupported predecessor schema/indexes/triggers: ' + table)
    if expected != observed:
        raise OSError('restricted migration unsupported predecessor schema/indexes/triggers')
    return expected


def transition_reference(store, predecessor):
    """Preserve the admitted predecessor; only the four operation objects change."""
    expected = admitted_reference(store, predecessor)
    target, triggers = _reference(store, 17)
    for key in target:
        if key[2] == 'external_operations':
            expected[key] = target[key]
    return expected, triggers


def _copy_operations(conn):
    conn.execute('INSERT INTO external_operations_v17 SELECT * FROM external_operations')


def _compare_operations(conn):
    # Compare every column including both key columns, using two independent
    # ordered readers before DROP. No count/head/hash assertion can hide loss.
    original = conn.execute('SELECT * FROM external_operations ORDER BY external_project_key,operation_key')
    rebuilt = conn.execute('SELECT * FROM external_operations_v17 ORDER BY external_project_key,operation_key')
    missing = object()
    for left, right in zip_longest(original, rebuilt, fillvalue=missing):
        if left is missing or right is missing or tuple(left) != tuple(right):
            raise OSError('restricted migration changed original operation columns or keys')


class _Writes:
    """SQLite authorizer: deny all mutations outside the current fixed stage.

    SQLite's internal catalog writes are needed by transactional DDL. They do
    not authorize direct writable_schema, ATTACH, temp objects or other DDL.
    Final exact catalog comparison independently checks the DDL result.
    """
    phase = 'read'

    def __call__(self, action, first, second, database, source):
        ok, deny = sqlite3.SQLITE_OK, sqlite3.SQLITE_DENY
        if database == 'temp' and first == 'sqlite_temp_master':
            # RENAME scans and rewrites the temp catalog even when it is empty.
            # Admission below requires emptiness; creating temp objects is denied.
            return ok if action == sqlite3.SQLITE_READ or (self.phase == 'ddl' and action == sqlite3.SQLITE_UPDATE) else deny
        if database not in (None, 'main'):
            return deny
        if action in (sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION, sqlite3.SQLITE_RECURSIVE):
            return ok
        if action == sqlite3.SQLITE_PRAGMA:
            return ok if first == 'table_info' or (first in {'foreign_key_check', 'integrity_check'} and second is None) else deny
        if action in (sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE, sqlite3.SQLITE_DELETE):
            if action == sqlite3.SQLITE_UPDATE and first == 'sqlite_sequence' and second == 'name' and self.phase == 'ddl':
                return ok  # ALTER TABLE's internal rename, checked by exact sequence equality.
            if first == 'sqlite_master' and self.phase == 'ddl':
                return ok
            if action == sqlite3.SQLITE_DELETE and first == 'external_operations' and self.phase == 'ddl':
                return ok  # SQLite DROP TABLE's implicit deletion; no tracking triggers remain.
            if action == sqlite3.SQLITE_INSERT:
                allowed = {'copy': {'external_operations_v17'}, 'version': {'schema_migrations'},
                           'profiles': {'provider_profiles'}, 'receipt': {'events'}}.get(self.phase, set())
                if first in allowed and source is None:
                    return ok
                if self.phase == 'receipt' and first == 'append_integrity' and source == 'events_append_integrity':
                    return ok
                if self.phase == 'profiles' and (first, source) in {
                        ('ledger_changes', 'ledger_provider_profiles_insert'),
                        ('append_integrity', 'ledger_changes_append_integrity')}:
                    return ok
            return deny
        if self.phase == 'ddl':
            if action == sqlite3.SQLITE_CREATE_TABLE and first == 'external_operations_v17':
                return ok
            if action == sqlite3.SQLITE_DROP_TABLE and first == 'external_operations':
                return ok
            if action == sqlite3.SQLITE_ALTER_TABLE and first == 'main' and second == 'external_operations_v17':
                return ok
            if action in (sqlite3.SQLITE_DROP_TRIGGER, sqlite3.SQLITE_CREATE_TRIGGER) and first in _TRIGGERS:
                return ok
            if action == sqlite3.SQLITE_CREATE_INDEX and second == 'external_operations_v17' and first.startswith('sqlite_autoindex_'):
                return ok
        return deny


def _migrate(store, conn, guard):
    """Refuse unsupported state; commit belongs to the authorized Store caller."""
    if not conn.in_transaction:
        raise RuntimeError('restricted migration needs the retained writer transaction')
    if conn.execute('SELECT name FROM temp.sqlite_schema LIMIT 1').fetchone() is not None:
        raise OSError('restricted migration requires an empty temporary schema')
    if [row[0] for row in conn.execute('SELECT version FROM schema_migrations ORDER BY version')] != list(range(1, 17)):
        raise OSError('restricted migration requires completed predecessor migrations 1 through 16')
    expected17, triggers = transition_reference(store, _schema(conn))
    # Missing profiles require the general route; this path grants no profile
    # additions or backfill authority. Integrity scans retain their real cost.
    store._register_provider_profiles(conn, admit=False)
    store._validate_integrity(conn)
    if conn.execute('PRAGMA foreign_key_check').fetchone() is not None:
        raise OSError('restricted migration predecessor foreign-key failure')
    from .store import DDL
    definition = DDL.split('CREATE TABLE IF NOT EXISTS external_operations(', 1)[1].split(') STRICT;', 1)[0]
    sequences = list(map(tuple, conn.execute('SELECT * FROM sqlite_sequence ORDER BY name')))
    event_head = conn.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0]
    guard.phase = 'ddl'
    for name in _TRIGGERS:
        conn.execute('DROP TRIGGER "' + name + '"')
    conn.execute('CREATE TABLE external_operations_v17(' + definition + ') STRICT')
    guard.phase = 'copy'
    _copy_operations(conn)
    guard.phase = 'read'
    _compare_operations(conn)
    guard.phase = 'ddl'
    conn.execute('DROP TABLE external_operations')
    conn.execute('ALTER TABLE external_operations_v17 RENAME TO external_operations')
    for sql in triggers:
        conn.execute(sql)
    guard.phase = 'read'
    if _schema(conn) != expected17:
        raise OSError('restricted migration resulting schema/constraints/indexes/triggers differ')
    if list(map(tuple, conn.execute('SELECT * FROM sqlite_sequence ORDER BY name'))) != sequences:
        raise OSError('restricted migration changed sequence state')
    guard.phase = 'version'
    conn.execute('INSERT INTO schema_migrations(version,applied_at) VALUES(17,?)', (stamp(),))
    guard.phase = 'receipt'
    store._record_open_contract(conn, migration_authorized=True)
    guard.phase = 'read'
    if [r[0] for r in conn.execute('SELECT version FROM schema_migrations ORDER BY version')] != list(range(1, 18)):
        raise OSError('restricted migration result version differs')
    added = list(conn.execute('SELECT * FROM events WHERE seq>? ORDER BY seq', (event_head,)))
    if (len(added) != 1 or added[0]['project_id'] is not None
            or (added[0]['event_type'], added[0]['subject_type'], added[0]['subject_id']) !=
               ('store.open-contract', 'store-schema', 'ordinary-open')
            or json.loads(added[0]['payload_json']) != {
                'schema_version': 17, 'code_sha256': store._open_code_digest(),
                'schema_sha256': store._schema_digest(conn)}):
        raise OSError('restricted migration unexpected history additions')
    store._validate_integrity(conn)
    if conn.execute('PRAGMA foreign_key_check').fetchone() is not None:
        raise OSError('restricted migration result foreign-key failure')


def migrate(store, conn):
    """Install the guard before any predecessor checks or mutations."""
    guard = _Writes()
    conn.set_authorizer(guard)
    try:
        _migrate(store, conn, guard)
    finally:
        conn.set_authorizer(None)


def reopen(store, conn, *, profile_additions=None):
    """Checked 17→17 publication; only a bound delta adds profile authority.

    The inherited grant is consumed by Store under its writer reservation.
    This fresh connection has prepared no writes. The authorizer permits only
    reads, the ordinary-open receipt and (with an exact delta) profile inserts
    plus their specific change-ledger/integrity triggers.
    Parent-side exact image comparison independently verifies the result.
    """
    guard = _Writes()
    conn.set_authorizer(guard)
    try:
        if not conn.in_transaction:
            raise RuntimeError('restricted publication needs the retained writer transaction')
        if conn.execute('SELECT name FROM temp.sqlite_schema LIMIT 1').fetchone() is not None:
            raise OSError('restricted publication requires an empty temporary schema')
        if [r[0] for r in conn.execute('SELECT version FROM schema_migrations ORDER BY version')] != list(range(1, 18)):
            raise OSError('restricted publication requires completed migrations 1 through 17')
        admitted_reference(store, _schema(conn), version=17)
        if profile_additions is not None:
            from .canonical import canonical_bytes, sha256_bytes
            from .execution import admitted_provider_profiles
            expected = {}
            for base in admitted_provider_profiles():
                for model in base.supported_models or (base.model_code,):
                    profile = base.select_model(model)
                    encoded = canonical_bytes(profile.definition())
                    actual = conn.execute('SELECT * FROM provider_profiles WHERE profile_id=?', (profile.profile_id,)).fetchone()
                    declaration = dict(profile_id=profile.profile_id, provider_code=profile.provider_code,
                        harness=profile.harness, model_code=profile.model_code,
                        definition_json=encoded.decode(), definition_sha256=sha256_bytes(encoded))
                    if actual is None:
                        expected[profile.profile_id] = declaration
                    elif any(actual[key] != value for key, value in declaration.items()):
                        raise OSError('profile transition immutable definition drift: '+profile.profile_id)
            if type(profile_additions) is not dict or expected != profile_additions:
                raise OSError('profile transition differs from exact authorized candidate additions')
        else:
            store._register_provider_profiles(conn, admit=False)
        store._validate_integrity(conn)
        if conn.execute('PRAGMA integrity_check').fetchone()[0] != 'ok':
            raise OSError('restricted publication database integrity failure')
        if conn.execute('PRAGMA foreign_key_check').fetchone() is not None:
            raise OSError('restricted publication foreign-key failure')
        if profile_additions:
            guard.phase = 'profiles'
            store._register_provider_profiles(conn)
            guard.phase = 'read'
        guard.phase = 'receipt'
        store._record_open_contract(conn, migration_authorized=True)
    finally:
        conn.set_authorizer(None)
