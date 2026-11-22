"""Portable synthetic schema16 capture/restore history for migration assurance.

The schema16 DDL digest binds the retained Store DDL plus its appended conversation
DDL, not a verifier result. Store source SHA-256:
6695bae9d56e857639e0b0c50749f3b073f4ee7c0b666ef54a41f7e98ce8640d.
Conversation schema source SHA-256:
b1c8ad187a9657499149a58737667fabf351c58d23a091709016e21252d2bc1b. Only the external-operation state CHECK changed
in schema17. Reconstruct that exact grammar, withhold migration17 in this child
process, and use real Store/restore operations to create nonempty history.

This is a synthetic compatibility fixture built with today's constructor, not a
historical binary or an independently qualified schema16 runtime. No producer
verification result supplies an expected result to the independent verifier.
"""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import sys

SCHEMA16_DDL_SHA256 = '85dd525a95eb42bd355e3adae39dbd856d952982b4723ac9a25c412b200484a0'


def build(root: Path):
    from lattice import store, run_budget
    # Patching is process-local: never alter a source file or the parent's Store.
    states17 = "'reserved','sealed','dispatched','terminal','withdrawn'"
    states16 = "'reserved','sealed','dispatched','terminal'"
    if store.SCHEMA_VERSION not in (17, 18) or store.DDL.count(states17) != 1:
        raise RuntimeError('schema16 fixture requires the declared schema17/18 bridge')
    # Remove only schema18's additive tables. The original digest below still
    # binds every byte of the historical16 grammar; it is never refreshed.
    ddl = store.DDL.replace(run_budget.DDL, '').replace(states17, states16)
    if hashlib.sha256(ddl.encode()).hexdigest() != SCHEMA16_DDL_SHA256:
        raise RuntimeError('schema16 grammar differs from retained provenance')
    store.DDL = ddl
    store.SCHEMA_VERSION = 16
    store.CHANGE_TABLES = tuple(t for t in store.CHANGE_TABLES if t not in run_budget.TABLES)
    store.LatticeStore._verify_current_views_against_change_ledger.__func__.__defaults__ = (store.CHANGE_TABLES,)
    store.LatticeStore._migrate_external_withdrawal = lambda self, conn: None
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from test_snapshot_independent import restored_seed

    class Factory:
        def mktemp(self, label):
            root.mkdir(parents=True, exist_ok=False)
            return root

    result = restored_seed.__wrapped__(Factory())
    with closing(sqlite3.connect(result['two'] / 'lattice.sqlite3')) as db:
        versions = [r[0] for r in db.execute('SELECT version FROM schema_migrations ORDER BY version')]
        external_count = db.execute('SELECT count(*) FROM external_operations').fetchone()[0]
        receipt_count = db.execute("SELECT count(*) FROM events WHERE event_type='snapshot.historical-restore'").fetchone()[0]
    if versions != list(range(1, 17)) or not external_count:
        raise RuntimeError('schema16 fixture did not create complete nonempty history')
    # Reproducible structure and grammar, fresh native identities per build.
    record = {'kind': 'synthetic-schema16-fixture', 'schema16_ddl_sha256': SCHEMA16_DDL_SHA256,
              'migration_versions': versions, 'external_operation_count': external_count,
              'restore_publications': receipt_count,
              'source_sha256': hashlib.sha256(Path(store.__file__).read_bytes()).hexdigest(),
              'builder_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
              'fixture_sha256': hashlib.sha256(Path(restored_seed.__wrapped__.__code__.co_filename).read_bytes()).hexdigest()}
    (root / 'fixture-provenance.json').write_text(json.dumps(record, indent=2) + '\n')
    print(json.dumps(record, sort_keys=True))


if __name__ == '__main__':
    build(Path(sys.argv[1]).resolve())
