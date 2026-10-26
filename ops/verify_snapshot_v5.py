"""Compatibility import and CLI for :mod:`lattice.snapshot_verification`.

Alias the module itself so existing callable identities, exceptions and consumers
that patch declared protocol constants retain their original behavior.
"""
from pathlib import Path
import sys

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from lattice import snapshot_verification as _verification


def main(argv=None):
    import argparse
    from contextlib import closing
    import json
    import sqlite3

    parser = argparse.ArgumentParser(description=_verification.__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    capture = commands.add_parser('capture', help='validate an immutable Backup/5 capture')
    capture.add_argument('root', type=Path)
    restore = commands.add_parser('restore', help='validate a standalone restored destination')
    restore.add_argument('database', type=Path)
    restore.add_argument('--blobs', type=Path, required=True)
    restore.add_argument('--pointer', type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == 'capture':
            result = _verification.verify_snapshot_v5(args.root)
        else:
            # This CLI accepts a frozen standalone image. Runtime integrations
            # supply a pinned transaction through the packaged callable instead.
            with closing(sqlite3.connect(args.database.resolve().as_uri() + '?mode=ro&immutable=1', uri=True)) as db:
                db.execute('BEGIN')
                result = _verification.verify_historical_restore(db, args.blobs,
                    pointer=_verification.document(args.pointer, _verification.ValidationLimits()))
    except _verification.SnapshotValidationError as error:
        parser.exit(1, str(error) + '\n')
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
else:
    # Keep the CLI discoverable on the legacy module alias, without making the
    # packaged implementation depend on the unpackaged ops directory.
    _verification.main = main
    sys.modules[__name__] = _verification
