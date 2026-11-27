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
WORK_RESULT_HEADER = '# work-result-delivery: '


def exact(path):
    path = Path(path).expanduser().absolute()
    if path.resolve() != path:
        raise ValueError('redirected CLI delivery dependency: ' + str(path))
    return path


def _load_bound(path, digest):
    path = exact(path)
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError('CLI delivery identity differs')
    return json.loads(raw)


def _verified_sources(delivery):
    seen = set()
    for binding in delivery['sources']:
        member = exact(binding['ref'])
        if str(member) in seen:
            raise ValueError('duplicate CLI delivery dependency')
        seen.add(str(member))
        with member.open('rb') as stream:
            if hashlib.file_digest(stream, 'sha256').hexdigest() != binding['sha256']:
                raise ValueError('CLI delivery dependency drift: ' + str(member))
    return seen


def load_delivery(path, digest):
    delivery = _load_bound(path, digest)
    if delivery['contract_version'] != 'LatticeHistoricalCLIDelivery/2.0':
        raise ValueError('unsupported CLI delivery contract')
    seen = _verified_sources(delivery)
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


def load_work_result_delivery(path, digest):
    from lattice.canonical import validate_generated_object_envelope

    delivery = _load_bound(path, digest)
    if (set(delivery) != {'contract_version', 'entry', 'installer_handoff', 'generated_object'}
            or delivery['contract_version'] != 'LatticeWorkResultCLIDelivery/1.0'):
        raise ValueError('unsupported work result CLI delivery contract')
    envelope = delivery['generated_object']
    validate_generated_object_envelope(envelope)
    if (envelope['role'] != 'canonical' or envelope['subject'] != 'lattice work result'
            or envelope['schema'] != {'name': 'lattice-work-result-cli-delivery', 'version': 1}):
        raise ValueError('work result CLI delivery envelope differs')
    handoff = delivery['installer_handoff']
    if not {delivery['entry'], handoff['installer'], handoff['validator']} <= _verified_sources(envelope):
        raise ValueError('unbound work result CLI dependency')
    if not os.access(delivery['entry'], os.X_OK):
        raise ValueError('work result CLI entry is not executable')
    return delivery


def _header(prefix, path, digest):
    reference = {'path': str(Path(path).absolute()), 'sha256': digest}
    return prefix + json.dumps(reference, sort_keys=True, separators=(',', ':')) + '\n'


def dispatcher(path, digest, delivery, *, work_result=None):
    q = shlex.quote
    result_header, result_route = '', ''
    if work_result is not None:
        result_path, result_digest, result_delivery = work_result
        result_header = _header(WORK_RESULT_HEADER, result_path, result_digest)
        result_route = ('if [ "${1-}" = work ] && [ "${2-}" = result ]; then\n'
                        f'  exec {q(result_delivery["entry"])} "$@"\n'
                        'fi\n')
    return (f'#!/bin/sh\n{MARKER}\n' + _header(HEADER, path, digest) + result_header
            + f'export AXISVI_ROOT={q(delivery["axisvi_root"])}\n'
            f'export OUTPORT_BIN={q(delivery["outport_bin"])}\n'
            + result_route + 'case "${1-}" in\n'
            f'  restore) exec {q(delivery["python_route"])} -I -B {q(delivery["entry"])} --delivery-sha256 {q(digest)} -- "$@" ;;\n'
            f'  *) exec {q(delivery["fallback"])} "$@" ;;\n'
            'esac\n').encode()


def _reference(line, prefix):
    reference = json.loads(line[len(prefix):])
    if not isinstance(reference, dict) or set(reference) != {'path', 'sha256'}:
        raise ValueError('managed CLI delivery header differs')
    return reference['path'], reference['sha256']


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
    path, digest = _reference(lines[2], HEADER)
    work_result = None
    if len(lines) > 3 and lines[3].startswith(WORK_RESULT_HEADER):
        result_path, result_digest = _reference(lines[3], WORK_RESULT_HEADER)
        work_result = result_path, result_digest, load_work_result_delivery(result_path, result_digest)
    if dispatcher(path, digest, load_delivery(path, digest), work_result=work_result) != content:
        raise ValueError('historical CLI dispatcher bytes differ')
    return content
