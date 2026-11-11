"""Exact managed handover for a retained historical restore CLI.

The dispatcher remains managed while ordinary runtime selectors advance. Its
restore route stays pinned until a qualified runtime replaces the bridge.
"""
from pathlib import Path
import hashlib
import json
import os
import shlex

MARKER = '# managed-by: lattice-installer-historical-v1'
HEADER = '# historical-delivery: '


def exact(path):
    path = Path(path).expanduser().absolute()
    if path.resolve() != path:
        raise ValueError('redirected CLI delivery dependency: ' + str(path))
    return path


def load_delivery(path, digest):
    path = exact(path)
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError('CLI delivery identity differs')
    delivery = json.loads(raw)
    if delivery['contract_version'] != 'LatticeHistoricalCLIDelivery/2.0':
        raise ValueError('unsupported CLI delivery contract')
    seen = set()
    for binding in delivery['sources']:
        member = exact(binding['ref'])
        if str(member) in seen:
            raise ValueError('duplicate CLI delivery dependency')
        seen.add(str(member))
        with member.open('rb') as stream:
            if hashlib.file_digest(stream, 'sha256').hexdigest() != binding['sha256']:
                raise ValueError('CLI delivery dependency drift: ' + str(member))
    required = {delivery['entry'], delivery['fallback'], delivery['validator']}
    required.update(delivery['base_python_members'])
    required.update(delivery['overlay_python_members'])
    if not required <= seen:
        raise ValueError('unbound CLI delivery entry or package')
    if not os.access(delivery['fallback'], os.X_OK):
        raise ValueError('ordinary CLI fallback is not executable')
    for root, key in ((delivery['base_package'], 'base_python_members'),
                      (delivery['overlay_package'], 'overlay_python_members')):
        root = exact(root)
        actual = sorted(str(p) for p in root.rglob('*.py') if '__pycache__' not in p.parts)
        if actual != delivery[key]:
            raise ValueError('CLI Python membership drift: ' + str(root))
    return delivery


def dispatcher(path, digest, delivery):
    header = json.dumps({'path': str(Path(path).absolute()), 'sha256': digest}, sort_keys=True, separators=(',', ':'))
    q = shlex.quote
    return (f'#!/bin/sh\n{MARKER}\n{HEADER}{header}\n'
            f'export AXISVI_ROOT={q(delivery["axisvi_root"])}\n'
            f'export OUTPORT_BIN={q(delivery["outport_bin"])}\n'
            'case "${1-}" in\n'
            f'  restore) exec {q(delivery["python_route"])} -I -B {q(delivery["entry"])} --delivery-sha256 {q(digest)} -- "$@" ;;\n'
            f'  *) exec {q(delivery["fallback"])} "$@" ;;\n'
            'esac\n').encode()


def retained_dispatcher(content):
    """Return only a completely reconstructed, dependency-checked dispatcher.

    A managed marker alone grants no handover. Malformed bridge state refuses
    before changing either runtime selector; foreign ordinary shims stay foreign.
    """
    lines = content.decode('utf-8').splitlines()
    if len(lines) < 2 or lines[1] != MARKER:
        return None
    if len(lines) < 3 or not lines[2].startswith(HEADER):
        raise ValueError('missing historical CLI delivery header')
    header = json.loads(lines[2][len(HEADER):])
    if set(header) != {'path', 'sha256'}:
        raise ValueError('historical CLI delivery header differs')
    delivery = load_delivery(header['path'], header['sha256'])
    if dispatcher(header['path'], header['sha256'], delivery) != content:
        raise ValueError('historical CLI dispatcher bytes differ')
    return content
