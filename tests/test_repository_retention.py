"""Planted native metadata oracle; no restic executable or product writes.

These checks concern inspection only, not real native authenticity/concurrency.
"""
from copy import deepcopy
import hashlib
from types import SimpleNamespace

import pytest

from lattice.canonical import canonical_bytes, generated_object
from lattice.repository_retention import PlanningLimits, inspect_plan
from lattice.snapshot_index import SnapshotResourceRefusal


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def native(number):
    return format(number, '064x')


P, N, R1, R2, UNUSED, FOREIGN, SCRUB, INTENT, HEALTH, DECOY = map(native, range(1, 11))
RID = native(90)
EPOCH = 123


class ReadOnlyNative:
    """Only immutable metadata dumps and complete census are in this seam."""
    repository_id = RID
    limits = SimpleNamespace(command_output_bytes=1024 * 1024)

    def __init__(self, home):
        self.home = home
        self.rows, self.members, self.commands = [], {}, []
        self.censuses = 0
        self.next_rows = None
        self.census_raw = None

    def check(self):
        pass

    def spool(self, raw):
        path = self.home / ('read-' + str(len(self.commands)))
        path.write_bytes(raw)
        return path

    def run(self, argv, *, output_limit):
        assert argv == ['snapshots', '--json'], 'mutation or unexpected native command'
        self.commands.append(tuple(argv))
        rows = self.rows if self.censuses == 0 or self.next_rows is None else self.next_rows
        self.censuses += 1
        return self.spool(self.census_raw if self.census_raw is not None else canonical_bytes(rows))

    def dump(self, snapshot, member, *, max_bytes):
        self.commands.append(('dump', snapshot, member))
        assert member in {'batch.json', 'checkpoint.json'} or member.startswith('n_'), 'payload read'
        return self.spool(self.members[(snapshot, member)])

    def operation(self, *args, **kwargs):
        raise AssertionError('inspection must not take capture mutation ownership')

    def batch(self, snapshot, files, *, purpose='data'):
        manifest = {'contract_version': 'LatticeRepositoryBatch/1.0', 'repository_id': RID,
                    'unit': 'fixture' + snapshot, 'purpose': purpose,
                    'files': {name: {'sha256': digest(raw), 'byte_count': len(raw)} for name, raw in files.items()}}
        self.members[(snapshot, 'batch.json')] = canonical_bytes(manifest)
        self.members.update({(snapshot, name): raw for name, raw in files.items()})
        row = {'id': snapshot, 'tags': ['lattice-purpose:' + purpose], 'paths': ['/' + name for name in files]}
        self.rows = [old for old in self.rows if old['id'] != snapshot] + [row]

    def receipt(self, snapshot):
        return {'repository_id': RID, 'snapshot': snapshot,
                'intent_sha256': digest(self.members[(snapshot, 'batch.json')]),
                'verified_epoch': EPOCH, 'basis': 'planted exact native admission'}

    def root(self, snapshot, body):
        self.batch(snapshot, {'checkpoint.json': canonical_bytes(body)})


@pytest.fixture
def graph(tmp_path):
    repo = ReadOnlyNative(tmp_path)
    payload = b'completed round and pending request'
    member = 'o_' + digest(payload)
    repo.batch(P, {member: payload, 'obsolete': b'stranded member of live batch'})
    repo.batch(DECOY, {member: payload})
    leaf = {'path': 'evidence/round', 'sha256': digest(payload), 'byte_count': len(payload),
            'snapshot': P, 'member': member, 'verified_epoch': EPOCH}
    node_raw = canonical_bytes({'leaf': leaf})
    node = digest(node_raw)
    repo.batch(N, {'n_' + node: node_raw})
    body = {'contract_version': 'LatticeRepositoryCheckpoint/1.0', 'repository_id': RID,
            'parent': None, 'parent_sha256': None, 'namespace': node,
            'batches': [repo.receipt(P), repo.receipt(N)], 'job': 'one',
            'semantic_qualification': None,
            'generated_object': generated_object(kind='lattice-repository-checkpoint',
                schema_name='lattice-repository-checkpoint', subject='restic:' + RID, role='snapshot',
                sources=[{'ref': 'fixture:planted-namespace', 'revision': node, 'sha256': None}])}
    repo.root(R1, body)
    child = {**body, 'parent': R1, 'parent_sha256': digest(repo.members[(R1, 'checkpoint.json')]),
             'batches': [], 'job': 'two'}
    repo.root(R2, child)
    repo.batch(UNUSED, {'unfinished': b'completed native admission before acknowledgment'})
    for snapshot, purpose in ((SCRUB, 'scrub'), (INTENT, 'scrub-intent'), (HEALTH, 'health')):
        repo.batch(snapshot, {'historical.json': b'opaque retained metadata'}, purpose=purpose)
    repo.rows.append({'id': FOREIGN, 'tags': [], 'paths': ['/foreign']})
    return repo, body, child, leaf


def inspect(repo, **kwargs):
    bounds = kwargs.pop('limits', PlanningLimits(census_bytes=100000, metadata_bytes=100000,
                                              snapshots=100, graph_steps=10000))
    return inspect_plan(repo, limits=bounds, references={'committed-success': [R2]}, **kwargs)


def rebind_node(graph, leaf):
    repo, body, child, _ = graph
    raw = canonical_bytes({'leaf': leaf})
    node = digest(raw)
    repo.batch(N, {'n_' + node: raw})
    body = {**body, 'namespace': node, 'batches': [repo.receipt(P), repo.receipt(N)]}
    repo.root(R1, body)
    repo.root(R2, {**child, 'namespace': node, 'parent_sha256': digest(repo.members[(R1, 'checkpoint.json')])})


@pytest.mark.oracle
def test_complete_ancestor_node_and_exact_leaf_graph(graph):
    repo, _, _, leaf = graph
    result = inspect(repo)
    newest = result['checkpoint_graphs'][R2]
    assert newest['ancestors'] == [R1]
    assert set(newest['required_native_ids']) == {R1, R2, P, N}
    assert newest['namespace_node_providers'] == [{'digest': digest(canonical_bytes({'leaf': leaf})), 'providers': [N]}]
    assert newest['leaves'] == [leaf]
    assert newest['logical_bytes'] == len(b'completed round and pending request')
    assert result['state'] == 'policy-required'
    assert result['retained_native_ids'] == sorted(row['id'] for row in repo.rows)
    assert result['classifications'][FOREIGN] == 'unknown-retained'
    assert result['classifications'][UNUSED] == 'unreleased-data-retained'
    assert all(result['classifications'][snapshot] == 'metadata-retained' for snapshot in (SCRUB, INTENT, HEALTH))
    assert result['forget_ids'] == []
    assert result['reclaimable_bytes'] is None and result['actual_freed_bytes'] is None
    assert not result['protection_coverage_complete'] and not result['backup5_semantics_verified']
    assert result['observation']['censuses'] == 2


@pytest.mark.contract
def test_explicit_policy_is_not_executable_permission(graph):
    result = inspect(graph[0], policy={'owner-input': 'uninterpreted'})
    assert result['state'] == 'prerequisite-required'
    assert result['forget_ids'] == [] and 'history-policy' not in result['prerequisites']


@pytest.mark.oracle
def test_parent_free_cover_drops_graph_ancestry_without_claiming_retirement(graph):
    repo, body, child, _ = graph
    repo.root(R2, {**child, 'parent': None, 'parent_sha256': None, 'batches': body['batches']})
    result = inspect(repo)
    assert set(result['checkpoint_graphs'][R2]['required_native_ids']) == {R2, P, N}
    assert R1 in result['retained_native_ids'] and not result['forget_ids']


@pytest.mark.regression
@pytest.mark.parametrize('defect', ['ancestor', 'node-cover', 'leaf-exact-snapshot', 'epoch-renewal', 'parent-hash'])
def test_graph_omissions_and_renewal_refuse(graph, defect):
    repo, body, child, leaf = graph
    if defect == 'ancestor':
        repo.rows = [row for row in repo.rows if row['id'] != R1]
        match = 'parent binding'
    elif defect == 'node-cover':
        repo.root(R1, {**body, 'batches': [repo.receipt(P)]})
        repo.root(R2, {**child, 'parent_sha256': digest(repo.members[(R1, 'checkpoint.json')])})
        match = 'covered provider'
    elif defect == 'parent-hash':
        repo.root(R2, {**child, 'parent_sha256': native(999)})
        match = 'parent binding'
    else:
        changed = {**leaf, **({'snapshot': DECOY} if defect == 'leaf-exact-snapshot' else {'verified_epoch': EPOCH + 1})}
        rebind_node(graph, changed)
        match = 'exact namespace leaf'
    with pytest.raises(OSError, match=match):
        inspect(repo)


@pytest.mark.contract
@pytest.mark.parametrize('defect', ['duplicate', 'truncated', 'drift', 'unavailable'])
def test_census_and_io_failure_never_become_empty_success(graph, defect):
    repo = graph[0]
    if defect == 'duplicate':
        repo.rows.append(deepcopy(repo.rows[0]))
        error, match = OSError, 'duplicate native'
    elif defect == 'truncated':
        repo.census_raw = b'['
        error, match = ValueError, None
    elif defect == 'drift':
        repo.next_rows = repo.rows + [{'id': native(99), 'tags': [], 'paths': ['/new']}]
        error, match = OSError, 'census changed'
    else:
        def unavailable(*args, **kwargs):
            raise OSError('unreachable native repository')
        repo.dump = unavailable
        error, match = OSError, 'unreachable'
    with pytest.raises(error, match=match):
        inspect(repo)


@pytest.mark.contract
@pytest.mark.parametrize('field', ['census_bytes', 'metadata_bytes', 'snapshots', 'graph_steps'])
def test_explicit_observation_bounds_refuse_incomplete_report(graph, field):
    bounds = dict(census_bytes=100000, metadata_bytes=100000, snapshots=100, graph_steps=10000)
    bounds[field] = 1
    with pytest.raises(SnapshotResourceRefusal):
        inspect(graph[0], limits=PlanningLimits(**bounds))


@pytest.mark.contract
def test_real_empty_census_is_complete_and_missing_reference_is_not(tmp_path):
    repo = ReadOnlyNative(tmp_path)
    limits = PlanningLimits(census_bytes=1000, metadata_bytes=1000, snapshots=10, graph_steps=100)
    result = inspect_plan(repo, limits=limits, references={})
    assert result['native_census_complete'] and result['native_ids'] == []
    with pytest.raises(OSError, match='protected reference missing'):
        inspect_plan(repo, limits=limits, references={'restore': [R1]})


@pytest.mark.regression
def test_untagged_foreign_snapshot_is_retained(graph):
    repo = graph[0]
    row = next(row for row in repo.rows if row['id'] == FOREIGN)
    row.pop('tags')
    result = inspect(repo)
    assert result['classifications'][FOREIGN] == 'unknown-retained'
    assert FOREIGN in result['retained_native_ids']
    assert result['forget_ids'] == []


@pytest.mark.regression
@pytest.mark.parametrize('tags', [None, 'foreign', {}, [1]])
def test_malformed_present_tags_refuse(graph, tags):
    repo = graph[0]
    next(row for row in repo.rows if row['id'] == FOREIGN)['tags'] = tags
    with pytest.raises(OSError, match='native snapshot tags unavailable'):
        inspect(repo)
