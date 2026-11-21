"""Publish one validated historical address; never removes any source bytes."""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
from pathlib import Path
import stat
import sys

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / 'code'))
import history as h
import verify_history as oracle


def register(work, password_file):
    work = h.checked(work)
    plan = h.load(work)
    report = oracle.receipt(work, plan)
    source = Path(plan['source'])
    h.no_consumers(source,plan=plan)
    oracle.compare(source, work / 'inventory.json',purpose='registration-source')
    password_file = h.checked(password_file)
    if (not password_file.is_file() or password_file.stat().st_nlink != 1
            or stat.S_IMODE(password_file.stat().st_mode) != 0o600
            or not password_file.is_relative_to(work) or password_file.stat().st_size > 65536):
        raise ValueError('retained private password file inside the operation is required')
    # Capture the credential route, never its contents in any public record.
    # A successful exact native snapshot lookup demonstrates that this retained
    # credential opens this repository; caller's ambient password is excluded.
    previous = {k: v for k, v in os.environ.items() if k.startswith('RESTIC_')}
    try:
        for key in previous:
            del os.environ[key]
        os.environ['RESTIC_PASSWORD_FILE'] = str(password_file)
        rows = json.loads(h.call(work, plan, ['snapshots', report['snapshot'], '--json']))
    finally:
        for key in list(os.environ):
            if key.startswith('RESTIC_'):
                del os.environ[key]
        os.environ.update(previous)
    archive = json.loads((work / 'archive.json').read_text())
    if len(rows) != 1 or rows[0]['id'] != report['snapshot'] or rows[0]['paths'] != [str(source)] or 'lattice-historical-unit:' + h.ev.sha256(work / 'plan.json') not in rows[0].get('tags', []):
        raise ValueError('retained key cannot establish exact historical snapshot')
    manifest = work / 'original-manifest.json'
    if manifest.exists():
        if h.ev.sha256(h.checked(manifest)) != plan['manifest']['sha256']:
            raise ValueError('retained manifest differs')
    else:
        content = (source / 'snapshot.json').read_bytes()
        if h.hashlib.sha256(content).hexdigest() != plan['manifest']['sha256']:
            raise ValueError('original manifest changed while retaining it')
        # Keep incomplete bytes private; RENAME_EXCL never replaces a winner.
        # The existing primitive synchronizes bytes before publication and the
        # parent directory after it. A death before publication is retryable.
        h.init.private_file(manifest, content)
    if h.ev.sha256(manifest) != plan['manifest']['sha256']:
        raise ValueError('original manifest changed while retaining it')
    bindings = {name: h.binding(work / (name + '.json')) for name in ('plan', 'inventory', 'archive', 'validation')}
    bindings.update(manifest=h.binding(manifest), helper=h.binding(h.HERE / 'history.py'),
                    python=plan['python'], password_file=h.binding(password_file))
    keys = [h.binding(h.checked(path)) for path in sorted((Path(plan['repository']) / 'keys').iterdir())]
    if not keys:
        raise ValueError('native encrypted repository keys must remain available')
    value = {'contract_version': 'LatticeHistoricalAddress/1.0', 'original_address': str(source),
             'operation': str(work), 'bindings': bindings, 'repository_keys': keys,
             'restoration_command': ['lattice', 'restore', str(source), '--to', 'NEW_DESTINATION'],
             'retirement_authorized': False}
    value['generated_object'] = h.envelope('lattice-historical-address', str(source), [*bindings.values(), *keys])
    alias = source.parent.parent / 'acceptance' / 'historical-custody' / 'addresses' / (h.hashlib.sha256(os.fsencode(source)).hexdigest() + '.json')
    h.checked(alias)
    if alias.exists():
        old = json.loads(alias.read_text())
        if any(old.get(k) != v for k, v in value.items() if k != 'generated_object'):
            raise ValueError('existing historical alias conflicts; never overwrite it')
    else:
        h.ev.atomic_json(alias, value)
    return {'address_record': str(alias), 'sha256': h.ev.sha256(alias), 'retirement_authorized': False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', required=True, type=Path)
    parser.add_argument('--password-file', required=True, type=Path)
    parser.add_argument('--plan-sha256', required=True)
    args = parser.parse_args()
    if h.ev.sha256(args.work / 'plan.json') != args.plan_sha256:
        parser.error('exact retained plan digest required')
    plan = h.load(args.work)
    with h.admitted(args.work, plan):
        print(json.dumps(register(args.work, args.password_file)))


if __name__ == '__main__':
    main()
