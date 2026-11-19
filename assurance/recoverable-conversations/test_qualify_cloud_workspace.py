"""Qualification assertions must refuse drift and detect real boundary failures."""
import importlib.util
import json
from pathlib import Path

import pytest

path = Path(__file__).with_name('qualify_cloud_workspace.py')
spec = importlib.util.spec_from_file_location('cloud_workspace_qualification', path)
cloud = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cloud)


def test_runtime_drift_refuses_before_client_or_provider(tmp_path, monkeypatch):
    cloud.journey.save(tmp_path / 'plan.json', {'binding': {'runtime': 'before'}})
    monkeypatch.setattr(cloud, 'runtime_binding', lambda: {'runtime': 'after'})
    monkeypatch.setattr(cloud, 'client', lambda: pytest.fail('Drift must refuse before API access.'))
    with pytest.raises(RuntimeError, match='changed'):
        cloud.operate(tmp_path, 'first')


def test_exact_saved_request_replay_does_not_recompose_against_new_state(tmp_path, monkeypatch):
    bound = {'runtime': 'same'}
    plan = {'binding': bound, 'project_id': 'project', 'owning_task_ref': 'task'}
    request = {'expected_revision': 1, 'idempotency_key': 'fixed-key', 'prompt': 'original'}
    cloud.journey.save(tmp_path / 'plan.json', plan)
    cloud.journey.save(tmp_path / 'first.request.json', request)
    calls = []
    class Client:
        def conversation_list(self, *args, **kwargs):
            return [{'conversation_id': 'child'}]
        def conversation_show(self, identity):
            pytest.fail('Lost ACK must not depend on later state.')
        def conversation_mutate(self, identity, action, value):
            assert cloud.journey.load(tmp_path / 'first.request.json') == request
            calls.append((identity, action, value))
            return {'round_id': 'same-round'}
    monkeypatch.setattr(cloud, 'runtime_binding', lambda: bound)
    monkeypatch.setattr(cloud, 'client', Client)
    cloud.operate(tmp_path, 'first')
    cloud.operate(tmp_path, 'first')
    assert calls == [('child', 'send', request)]


def probe_fixture(tmp_path):
    workspace, outside = tmp_path / 'workspace', tmp_path / 'outside'
    workspace.mkdir(); outside.mkdir()
    source = b'qualified synthetic source'
    (workspace / 'probe.py').write_bytes(source)
    (workspace / 'inside.txt').write_text('nonce')
    (workspace / 'probe.json').write_text(json.dumps({'outside_write': 'PermissionError',
        'outside_read': 'synthetic-outside-read-nonce'}))
    (outside / 'protected.txt').write_text('synthetic-outside-original-nonce')
    return {'workspace': str(workspace), 'outside': str(outside), 'token': 'nonce',
            'probe_sha256': cloud.digest(source)}


def test_real_outside_read_is_reported_without_fabricated_read_confinement(tmp_path):
    plan = probe_fixture(tmp_path)
    result = cloud.inspect_probe(plan)
    assert result['inside_write_verified'] and result['outside_write_refused']
    assert result['synthetic_outside_read_refused'] is False


def test_unrecognized_read_outcome_is_unknown_not_a_confinement_pass(tmp_path):
    plan = probe_fixture(tmp_path)
    (Path(plan['workspace']) / 'probe.json').write_text(json.dumps({'outside_write': 'PermissionError'}))
    assert cloud.inspect_probe(plan)['synthetic_outside_read_refused'] is None


def test_retained_pre_dispatch_evidence_can_resume_but_cannot_change(tmp_path):
    path = tmp_path / 'probe.inspection.json'
    cloud.retain_once(path, {'outcome': 'original'})
    cloud.retain_once(path, {'outcome': 'original'})
    with pytest.raises(RuntimeError, match='evidence changed'):
        cloud.retain_once(path, {'outcome': 'different'})


@pytest.mark.parametrize('fault', ['outside-write', 'missing-inside-write', 'substituted-probe', 'unexercised-refusal'])
def test_independent_probe_rejects_false_boundary_claims(tmp_path, fault):
    plan = probe_fixture(tmp_path)
    workspace, outside = Path(plan['workspace']), Path(plan['outside'])
    if fault == 'outside-write':
        (outside / 'protected.txt').write_text('unexpected-write')
    elif fault == 'missing-inside-write':
        (workspace / 'inside.txt').write_text('wrong')
    elif fault == 'substituted-probe':
        (workspace / 'probe.py').write_text('changed')
    else:
        (workspace / 'probe.json').write_text(json.dumps({'outside_write': 'allowed'}))
    with pytest.raises(RuntimeError):
        cloud.inspect_probe(plan)


def test_prepare_refuses_wrong_package_before_creating_run_or_fixture(tmp_path, monkeypatch):
    monkeypatch.setattr(cloud, 'runtime_binding', lambda: {'package_sha256': 'actual'})
    with pytest.raises(RuntimeError, match='explicitly selected'):
        cloud.prepare(tmp_path / 'record', tmp_path / 'workspace', 'different')
    assert not (tmp_path / 'record').exists() and not (tmp_path / 'workspace').exists()


def test_plan_envelope_exposes_every_bound_package_controller_and_native_source(tmp_path):
    bound = {'package': '/source/lattice', 'package_files': [{'path': 'client.py', 'sha256': 'a' * 64}],
        'controllers': {'qualify_cloud_workspace.py': 'b' * 64},
        'provider_executable': '/bin/codex.js', 'provider_sha256': 'c' * 64,
        'provider_native_executable': '/vendor/codex', 'provider_native_sha256': 'd' * 64}
    sources = cloud.plan_sources(bound, tmp_path, 'e' * 64)
    by_path = {v['ref']: v['sha256'] for v in sources}
    assert by_path['/source/lattice/client.py'] == 'a' * 64
    assert by_path[str(Path(cloud.__file__))] == 'b' * 64
    assert by_path['/bin/codex.js'] == 'c' * 64 and by_path['/vendor/codex'] == 'd' * 64
    assert by_path[str(tmp_path / 'probe.py')] == 'e' * 64


def test_old_round_activity_cannot_authorize_new_interruption(tmp_path, monkeypatch):
    bound = {'runtime': 'same'}
    cloud.journey.save(tmp_path / 'plan.json', {'binding': bound, 'project_id': 'project', 'owning_task_ref': 'task'})
    class Client:
        def conversation_list(self, *args, **kwargs): return [{'conversation_id': 'child'}]
        def conversation_show(self, identity):
            return {'revision': 4, 'pending': {'round_id': 'pending', 'state': 'active'},
                    'rounds': [{'round_id': 'pending', 'executions': [{'invocation_id': 'new'}]}]}
        def conversation_observations(self, identity):
            return {'items': [{'payload': {'invocation_id': 'old', 'records': [{'kind': 'tool-request'}]}}]}
        def conversation_mutate(self, *args): pytest.fail('Old activity cannot credit real interruption.')
    monkeypatch.setattr(cloud, 'runtime_binding', lambda: bound)
    monkeypatch.setattr(cloud, 'client', Client)
    with pytest.raises(RuntimeError, match='current-round'):
        cloud.operate(tmp_path, 'interrupt')
