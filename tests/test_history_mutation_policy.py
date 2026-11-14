"""History must obey retention contracts as well as reproduce current rows."""
import re

import pytest

from lattice import LatticeStore
from lattice.canonical import opaque_id, stamp
from lattice.store import CHANGE_TABLES, DDL, HISTORY_FORBIDDEN_OPERATIONS


def test_history_policy_covers_every_unconditional_ddl_prohibition():
    # This recognizes only the owned DDL's fixed unconditional trigger form.
    # Conditional steering/round updates have separate transition contracts.
    declarations = {(operation.lower(), table) for operation, table in re.findall(
        r'CREATE TRIGGER IF NOT EXISTS \w+ BEFORE (UPDATE|DELETE) ON (\w+)\s+BEGIN SELECT RAISE\(ABORT,', DDL)
        if table in CHANGE_TABLES}
    policy = {(operation, table) for operation, tables in HISTORY_FORBIDDEN_OPERATIONS.items() for table in tables}
    assert declarations == policy


@pytest.mark.parametrize('operation,table', [
    (operation, table) for operation, tables in HISTORY_FORBIDDEN_OPERATIONS.items() for table in sorted(tables)
])
def test_validly_hashed_forbidden_change_is_not_valid_history(lattice_env, operation, table):
    store = lattice_env['store']
    with store.transaction() as connection:
        store._verify_integrity_chain(connection)
        # Native ledger-insert triggers construct a valid chain. The chain
        # verifier owns this semantic check independently of view replay.
        connection.execute('INSERT INTO ledger_changes(change_id,table_name,operation,primary_key_json,row_json,occurred_at) VALUES(?,?,?,?,?,?)',
                           (opaque_id('change'), table, operation, '{}', None if operation == 'delete' else '{}', stamp()))
    with store._connect() as connection, pytest.raises(OSError, match='forbidden .* immutable/retained'):
        store._verify_integrity_chain(connection)


@pytest.mark.parametrize('operation', ['delete', 'update'])
@pytest.mark.parametrize('restore_current_row', [False, True])
def test_ordinary_open_rejects_forbidden_profile_history_even_after_row_restoration(lattice_env, operation, restore_current_row):
    store = lattice_env['store']
    with store.transaction() as connection:
        row = connection.execute("SELECT * FROM provider_profiles WHERE provider_code!='openai' LIMIT 1").fetchone()
        trigger = 'provider_profiles_no_' + operation
        sql = connection.execute('SELECT sql FROM sqlite_schema WHERE name=?', (trigger,)).fetchone()[0]
        connection.execute('DROP TRIGGER ' + trigger)
        if operation == 'delete':
            connection.execute('DELETE FROM provider_profiles WHERE profile_id=?', (row['profile_id'],))
            if restore_current_row:
                connection.execute('INSERT INTO provider_profiles VALUES(?,?,?,?,?,?,?)', tuple(row))
        else:
            connection.execute('UPDATE provider_profiles SET definition_sha256=? WHERE profile_id=?', ('0' * 64, row['profile_id']))
            if restore_current_row:
                connection.execute('UPDATE provider_profiles SET definition_sha256=? WHERE profile_id=?', (row['definition_sha256'], row['profile_id']))
        connection.execute(sql)
        # Current-state replay alone accepts these fully tracked mutations.
        store._verify_current_views_against_change_ledger(connection)
    # Absent/drifted rows may hit the existing catalog guard first. Once the
    # exact row is restored, only the historical prohibition detects the fault.
    message = 'forbidden .* immutable/retained provider_profiles' if restore_current_row else 'profile'
    with pytest.raises(OSError, match=message):
        LatticeStore(store.config)
