"""Bounded read-only retention prerequisites, never authority to forget.

Native metadata is the graph authority; no rebuildable catalog is consulted.
All objects remain retained until policy and protection consumers are deployed.
Read-command spools are written by Repository.run in its existing control home.
"""
from __future__ import annotations

from dataclasses import dataclass
import math
from pathlib import Path
import re

from . import canonical, snapshot_index, snapshot_repository
from .canonical import canonical_bytes, generated_object, strict_json_loads, validate_generated_object_envelope
from .snapshot_index import checked_path, DEFAULT_LIMITS, SnapshotResourceRefusal
from .snapshot_repository import exact_id, identity, sha


@dataclass(frozen=True)
class PlanningLimits:
    census_bytes: int
    metadata_bytes: int
    snapshots: int
    graph_steps: int

    def __post_init__(self):
        if any(type(value) is not int or value <= 0 for value in vars(self).values()):
            raise ValueError('positive explicit planning observation bounds required')


def _epoch(value):
    if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
        raise OSError('invalid original admission verification epoch')
    return value


def inspect_plan(repo, *, limits: PlanningLimits, references, policy=None):
    """Inspect all checkpoint graphs within explicit bounds; retain everything.

    `references` maps caller-supplied protection reasons to exact native IDs.
    It is not an assertion that installed pin/consumer discovery is complete.
    `policy` records uninterpreted explicit input, or None for policy-required.
    No capture operation lease, native check, admission or payload restore runs.
    Any incomplete observation raises instead of publishing a partial plan.
    """
    if not isinstance(references, dict) or policy is not None and not isinstance(policy, dict):
        raise ValueError('reference mapping and explicit policy object or None required')
    for reason, ids in references.items():
        if not isinstance(reason, str) or not reason or not isinstance(ids, list):
            raise ValueError('named reference lists required')
        for native in ids:
            exact_id(native)
    request = {'repository_id': repo.repository_id, 'limits': vars(limits),
               'references': references, 'policy': policy}
    # Freeze caller inputs before I/O; a caller mutation cannot alter the bind.
    request = strict_json_loads(canonical_bytes(request))
    references, policy = request['references'], request['policy']
    sources = []
    reads, used, steps = {}, 0, 0

    def step():
        nonlocal steps
        steps += 1
        if steps > limits.graph_steps:
            raise SnapshotResourceRefusal('retention graph work budget')
        repo.check()

    def census():
        path = repo.run(['snapshots', '--json'], output_limit=limits.census_bytes)
        if path.stat().st_size > limits.census_bytes:
            raise SnapshotResourceRefusal('retention census byte budget')
        raw = path.read_bytes()
        rows = strict_json_loads(raw)
        if rows is None:  # Native empty nil slice, as in snapshot_rows.
            rows = []
        if not isinstance(rows, list):
            raise OSError('retention census must be an array')
        if len(rows) > limits.snapshots:
            raise SnapshotResourceRefusal('retention snapshot count budget')
        found = {}
        for row in rows:
            step()
            if not isinstance(row, dict):
                raise OSError('invalid native snapshot row')
            native = exact_id(row.get('id'))
            if native in found:
                raise OSError('duplicate native snapshot identity')
            tags = row.get('tags', [])  # Restic omits empty tags in snapshot JSON.
            if not isinstance(tags, list) or any(not isinstance(tag, str) for tag in tags):
                raise OSError('native snapshot tags unavailable')
            found[native] = {**row, 'tags': tags}
        sources.append({'ref': str(path), 'revision': None, 'sha256': sha(raw)})
        return found

    native = census()
    for ids in references.values():
        for snapshot in ids:
            if snapshot not in native:
                raise OSError('protected reference missing from native census: ' + snapshot)

    def read(snapshot, member):
        nonlocal used
        step()
        key = (snapshot, member)
        if key not in reads:
            if snapshot not in native:
                raise OSError('native dependency missing: ' + snapshot)
            remaining = limits.metadata_bytes - used
            if remaining <= 0:
                raise SnapshotResourceRefusal('retention aggregate metadata byte budget')
            path = repo.dump(snapshot, member, max_bytes=min(remaining, repo.limits.command_output_bytes))
            size = path.stat().st_size
            if size > remaining or size > repo.limits.command_output_bytes:
                raise SnapshotResourceRefusal('retention metadata byte budget')
            raw = path.read_bytes()
            used += len(raw)
            value = strict_json_loads(raw)
            if canonical_bytes(value) != raw:
                raise OSError('noncanonical native retention metadata')
            reads[key] = (raw, value)
            sources.append({'ref': 'restic:' + repo.repository_id + ':' + snapshot + '/' + member,
                            'revision': None, 'sha256': sha(raw)})
        return reads[key]

    manifests, roots, classifications = {}, {}, {}
    for snapshot, row in sorted(native.items()):
        step()
        purposes = [tag for tag in row['tags'] if tag.startswith('lattice-purpose:')]
        if purposes != ['lattice-purpose:data']:
            classifications[snapshot] = 'metadata-retained' if len(purposes) == 1 and purposes[0] in {
                'lattice-purpose:scrub', 'lattice-purpose:scrub-intent', 'lattice-purpose:health'} else 'unknown-retained'
            continue
        _, manifest = read(snapshot, 'batch.json')
        if (not isinstance(manifest, dict) or manifest.get('contract_version') != 'LatticeRepositoryBatch/1.0'
                or manifest.get('repository_id') != repo.repository_id or manifest.get('purpose') != 'data'
                or not isinstance(manifest.get('files'), dict)):
            raise OSError('native data batch metadata differs')
        for member, item in manifest['files'].items():
            step()
            if (not re.fullmatch(r'[A-Za-z0-9_.-]{1,128}', member) or member in ('.', '..')
                    or not isinstance(item, dict) or type(item.get('byte_count')) is not int or item['byte_count'] < 0):
                raise OSError('invalid batch member')
            exact_id(item.get('sha256'))
        manifests[snapshot] = manifest
        paths = row.get('paths')
        if not isinstance(paths, list) or any(not isinstance(path, str) for path in paths):
            raise OSError('native data batch paths unavailable')
        if any(Path(path).name == 'checkpoint.json' for path in paths) != ('checkpoint.json' in manifest['files']):
            raise OSError('native checkpoint membership differs')
        if 'checkpoint.json' in manifest['files']:
            if set(manifest['files']) != {'checkpoint.json'}:
                raise OSError('ambiguous native checkpoint batch')
            raw, body = read(snapshot, 'checkpoint.json')
            if manifest['files']['checkpoint.json'] != {'sha256': sha(raw), 'byte_count': len(raw)}:
                raise OSError('native checkpoint manifest binding differs')
            if (not isinstance(body, dict) or body.get('contract_version') != 'LatticeRepositoryCheckpoint/1.0'
                    or body.get('repository_id') != repo.repository_id):
                raise OSError('checkpoint repository/contract differs')
            validate_generated_object_envelope(body['generated_object'])
            roots[snapshot] = body
            classifications[snapshot] = 'checkpoint-retained'
        else:
            classifications[snapshot] = 'unreleased-data-retained'

    graphs = {}
    for snapshot, body in sorted(roots.items()):
        chain, chain_seen, cover = [], set(), {}
        current = snapshot
        while current is not None:
            step()
            exact_id(current)
            if current in chain_seen or current not in roots:
                raise OSError('checkpoint ancestor missing/cyclic')
            chain_seen.add(current)
            chain.append(current)
            old = roots[current]
            if not isinstance(old['batches'], list):
                raise OSError('checkpoint batch cover unavailable')
            for receipt in old['batches']:
                step()
                batch = exact_id(receipt['snapshot'])
                if (batch not in manifests or receipt['repository_id'] != repo.repository_id
                        or receipt['intent_sha256'] != sha(reads[(batch, 'batch.json')][0])):
                    raise OSError('checkpoint batch receipt binding differs')
                _epoch(receipt['verified_epoch'])
                if batch in cover and cover[batch] != receipt:
                    raise OSError('ambiguous batch cover receipt')
                cover[batch] = receipt
            parent = old['parent']
            if parent is None:
                if old['parent_sha256'] is not None:
                    raise OSError('parent-free checkpoint has parent hash')
            elif parent not in roots or sha(reads[(parent, 'checkpoint.json')][0]) != old['parent_sha256']:
                raise OSError('checkpoint parent binding differs')
            current = parent

        providers = {}
        for batch in sorted(cover):
            for member in manifests[batch]['files']:
                step()
                if member.startswith('n_'):
                    digest = exact_id(member[2:])
                    if manifests[batch]['files'][member]['sha256'] != digest:
                        raise OSError('namespace provider digest differs')
                    providers.setdefault(digest, []).append(batch)
        stack = [(body['namespace'], '')] if body['namespace'] is not None else []
        seen, paths, parents, nodes, leaves = set(), set(), set(), [], []
        while stack:
            step()
            digest, prefix = stack.pop()
            exact_id(digest)
            if digest in seen or digest not in providers:
                raise OSError('namespace node repeated/missing covered provider')
            seen.add(digest)
            # All covering batches are retained; one exact provider supplies bytes.
            batch = providers[digest][0]
            member = 'n_' + digest
            raw, value = read(batch, member)
            if sha(raw) != digest or len(raw) != manifests[batch]['files'][member]['byte_count']:
                raise OSError('namespace node provider binding differs')
            nodes.append({'digest': digest, 'providers': providers[digest]})
            if isinstance(value, dict) and set(value) == {'children'}:
                children = value['children']
                if not isinstance(children, dict) or not 1 <= len(children) <= 16 or len(prefix) >= 64:
                    raise OSError('invalid namespace branch')
                for branch, child in sorted(children.items()):
                    if len(branch) != 1 or branch not in '0123456789abcdef':
                        raise OSError('invalid namespace radix')
                    stack.append((child, prefix + branch))
                continue
            if not isinstance(value, dict) or set(value) != {'leaf'} or not isinstance(value['leaf'], dict):
                raise OSError('invalid namespace node')
            entry = value['leaf']
            if set(entry) != {'path', 'sha256', 'byte_count', 'snapshot', 'member', 'verified_epoch'}:
                raise OSError('invalid namespace leaf')
            name = checked_path(entry['path'], DEFAULT_LIMITS)
            if name in paths or not sha(name.encode()).startswith(prefix):
                raise OSError('duplicate/misrouted namespace path')
            paths.add(name)
            parts = name.split('/')
            parents.update('/'.join(parts[:i]) for i in range(1, len(parts)))
            target = exact_id(entry['snapshot'])
            if target not in cover or entry['member'] not in manifests[target]['files']:
                raise OSError('exact namespace leaf batch/member missing')
            expected = manifests[target]['files'][entry['member']]
            if (type(entry['byte_count']) is not int or entry['byte_count'] < 0
                    or expected != {'sha256': entry['sha256'], 'byte_count': entry['byte_count']}
                    or _epoch(entry['verified_epoch']) != cover[target]['verified_epoch']):
                raise OSError('exact namespace leaf binding/verification epoch differs')
            leaves.append(entry)
        if paths & parents:
            raise OSError('namespace file/directory prefix conflict')
        graphs[snapshot] = {'ancestors': chain[1:], 'batch_cover': sorted(cover),
            'required_native_ids': sorted(set(chain) | set(cover)),
            'namespace_node_providers': sorted(nodes, key=lambda node: node['digest']),
            'leaves': sorted(leaves, key=lambda leaf: leaf['path']),
            'logical_bytes': sum(leaf['byte_count'] for leaf in leaves),
            'semantic_qualification_present': body.get('semantic_qualification') is not None}

    if census() != native:
        raise OSError('native census changed during read-only retention observation')
    for module_path in (__file__, canonical.__file__, snapshot_index.__file__, snapshot_repository.__file__):
        sources.append({'ref': str(module_path), 'revision': None, 'sha256': identity(module_path)[0]})
    sources.append({'ref': 'retention:inspection-request', 'revision': None, 'sha256': sha(canonical_bytes(request))})
    return {'generated_object': generated_object(kind='lattice-retention-inspection',
                schema_name='lattice-retention-inspection', role='snapshot',
                subject='restic:' + repo.repository_id, sources=sources),
        'contract_version': 'LatticeRetentionInspection/1.0', 'request': request,
        'state': 'policy-required' if policy is None else 'prerequisite-required',
        'prerequisites': ['history-policy'] * (policy is None) + [
            'durable-protection-and-consumer-coverage', 'committed-success-consumer-migration',
            'authenticated-retirement-and-scrub-migration'],
        'native_census_complete': True, 'atomic_repository_view': False,
        'protection_coverage_complete': False, 'backup5_semantics_verified': False,
        'native_ids': sorted(native), 'classifications': classifications,
        'checkpoint_graphs': graphs, 'protected_references': references,
        'retained_native_ids': sorted(native), 'forget_ids': [],
        'reclaimable_bytes': None, 'actual_freed_bytes': None,
        'byte_claim_basis': 'namespace logical lengths only; native/exclusive allocation unobserved',
        'observation': {'metadata_bytes': used, 'graph_steps': steps,
                        'metadata_members': len(reads), 'censuses': 2}}
