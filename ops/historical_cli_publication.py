"""Predecessor-checked CLI-only replacement using the managed delivery boundary.

Source lineage is distinct from the currently published predecessor. Retained
dispatcher bytes make retry and rollback unambiguous after atomic replacement.
The caller supplies the existing verified installer owner and delivery verifier.
"""
import ast
import hashlib
import stat


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def require_handoff(bridge, delivery, *, retained=False):
    required = delivery['installer_handoff']
    installer = bridge.exact(required['installer'])
    validator = bridge.exact(required['validator'])
    text = installer.read_text()
    nodes = [node for node in ast.parse(text).body
             if isinstance(node, ast.FunctionDef) and node.name == 'install_links']
    if (len(nodes) != 1
            or digest(ast.get_source_segment(text, nodes[0]).encode()) != required['install_links_sha256']):
        raise ValueError('qualified ordinary installer handoff differs')
    if digest(validator.read_bytes()) == required['validator_sha256']:
        return
    # The predecessor already binds its frozen runtime verifier through _binding.
    # Keep the live installer check and require the exact historically reviewed bytes.
    if retained:
        archive_validator = bridge.exact(delivery['validator'])
        if digest(archive_validator.read_bytes()) == required['validator_sha256']:
            return
    raise ValueError('qualified ordinary installer handoff differs')


def _binding(bridge, reference):
    path = bridge.exact(reference['path'])
    delivery = bridge.load_delivery(path, reference['sha256'])
    work_result = None
    if 'work_result' in reference:
        result = reference['work_result']
        if set(result) != {'path', 'sha256'}:
            raise ValueError('work result CLI reference differs')
        result_path = bridge.exact(result['path'])
        result_delivery = bridge.load_work_result_delivery(result_path, result['sha256'])
        work_result = result_path, result['sha256'], result_delivery
        require_handoff(bridge, result_delivery)
    body = bridge.dispatcher(path, reference['sha256'], delivery, work_result=work_result)
    return delivery, body


def _same_restore(before, after):
    return all(before[key] == after[key] for key in ('path', 'sha256'))


def prepare(bridge, destination, predecessor, successor):
    destination = bridge.exact(destination)
    if 'work_result' in predecessor and 'work_result' not in successor:
        successor = {**successor, 'work_result': predecessor['work_result']}
    before, old = _binding(bridge, predecessor)
    after, new = _binding(bridge, successor)
    if not _same_restore(predecessor, successor):
        require_handoff(bridge, before, retained=True)
        require_handoff(bridge, after)
    for key in ('fallback', 'axisvi_root', 'outport_bin'):
        if before[key] != after[key]:
            raise ValueError('CLI-only publication changes ordinary routing: '+key)
    if destination.read_bytes() != old or not destination.is_file():
        raise ValueError('publication predecessor does not match the current shim')
    return {'contract_version': 'HistoricalCLIOnlyTransition/1.0',
            'destination': str(destination), 'mode': stat.S_IMODE(destination.stat().st_mode),
            'predecessor': {**predecessor, 'dispatcher': old.decode(), 'dispatcher_sha256': digest(old)},
            'successor': {**successor, 'dispatcher': new.decode(), 'dispatcher_sha256': digest(new)}}


def preflight(owner, bridge, plan, action):
    if action not in ('publish', 'rollback') or plan['contract_version'] != 'HistoricalCLIOnlyTransition/1.0':
        raise ValueError('unsupported historical CLI transition')
    destination = bridge.exact(plan['destination'])
    if destination != owner.SHIM.absolute():
        raise ValueError('CLI destination differs from the native installer owner')
    bodies = {}
    for key in ('predecessor', 'successor'):
        bodies[key] = plan[key]['dispatcher'].encode()
        if digest(bodies[key]) != plan[key]['dispatcher_sha256']:
            raise ValueError('retained dispatcher bytes differ: '+key)
    before, old = _binding(bridge, plan['predecessor'])
    changes_restore = not _same_restore(plan['predecessor'], plan['successor'])
    if old != bodies['predecessor']:
        raise ValueError('reconstructed predecessor differs')
    if changes_restore:
        require_handoff(bridge, before, retained=True)
    if action == 'publish':
        if 'work_result' in plan['predecessor'] and 'work_result' not in plan['successor']:
            raise ValueError('publication would remove the retained work result reader')
        after, new = _binding(bridge, plan['successor'])
        if new != bodies['successor']:
            raise ValueError('reconstructed successor differs')
        for key in ('fallback', 'axisvi_root', 'outport_bin'):
            if before[key] != after[key]:
                raise ValueError('CLI-only publication changes ordinary routing: '+key)
        if changes_restore:
            require_handoff(bridge, after)
    if owner.read_maintenance_record() is not None:
        raise ValueError('active native maintenance prevents CLI-only publication')
    info = destination.lstat()
    if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != plan['mode']:
        raise ValueError('CLI path type or mode differs')
    current = destination.read_bytes()
    if current not in bodies.values():
        raise ValueError('foreign launcher bytes; no overwrite')
    wanted = bodies['successor' if action == 'publish' else 'predecessor']
    return destination, wanted, current == wanted


def transition(owner, bridge, plan, action):
    """Use the existing native maintenance lock and synchronized atomic writer.

    Single-operator publication is the managed-writer contract. Rollback changes
    the command only; the data owner must first settle any dependent alias or
    reversible original disposition that needs the newer reader.
    """
    with owner.maintenance_lock():
        destination, body, already = preflight(owner, bridge, plan, action)
        if not already:
            owner.write_atomic(destination, body, mode=plan['mode'])
        else:
            # Complete a prior rename whose directory sync was interrupted.
            owner.sync_directory(destination.parent)
        if destination.read_bytes() != body:
            raise ValueError('CLI publication did not retain exact bytes')
        return {'action': action, 'disposition': 'already-selected' if already else 'selected',
                'destination': str(destination), 'dispatcher_sha256': digest(body),
                'service_changed': False, 'runtime_selectors_changed': False}
