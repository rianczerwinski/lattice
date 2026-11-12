"""Accepted operator configuration through batch retirement; recorded disposal only."""
from contextlib import closing
import os
import subprocess
from types import SimpleNamespace

import pytest

from lattice import backup_operator, backup_repository, payload_retirement as scheduler
from lattice import payload_scratch
from lattice.canonical import canonical_bytes, strict_json_loads
from lattice.repository_operation import operation
from lattice.snapshot_repository import Repository, sha


def _write(path, value):
    path.write_bytes(canonical_bytes(value))


@pytest.fixture
def batch_configuration(tmp_path, monkeypatch):
    for name in ('source', 'repository', 'kit', 'control', 'jobs'):
        (tmp_path / name).mkdir()
    fixture = SimpleNamespace(
        home=tmp_path, source=tmp_path / 'source', repository=tmp_path / 'repository',
        control=tmp_path / 'control', kit=tmp_path / 'kit',
        config_path=tmp_path / 'operator.json', dispositions=[], opportunities=[], bindings=[])
    (fixture.kit / 'restic').write_bytes(b'non-executable identity fixture; never launched')
    _write(fixture.kit / 'recovery.json', {
        'repository_id': 'a' * 64,
        'binary_sha256': sha((fixture.kit / 'restic').read_bytes())})
    # Retirement must bind identity without selecting an unrelated baseline.
    (fixture.control / 'selected.json').write_bytes(b'not a readable baseline')
    fixture.config = {
        'contract_version': 'BackupOperator/1.0', 'source': str(fixture.source),
        'control_root': str(tmp_path / 'jobs'), 'reason': 'recorded retirement config regression',
        'worker_limits': {'wall_seconds': 30}, 'capture_limits': {}, 'max_age_seconds': 3600,
        'volume_reservation_required': True,
        'backend': {'kind': 'restic-online-v1', 'repository': str(fixture.repository),
                    'kit': str(fixture.kit), 'control': str(fixture.control)}}
    _write(fixture.config_path, fixture.config)
    original_retire = payload_scratch.PayloadScratch.retire
    original_bind = backup_repository.bind

    def record_dispose(path, directory):
        assert path.is_relative_to(fixture.control)
        assert path.exists()
        fixture.dispositions.append({'path': str(path), 'directory': directory})

    def record_retire(owner, **kwargs):
        assert kwargs == {'max_seconds': scheduler.UNIT_SECONDS,
                          'max_plan_entries': scheduler.UNIT_ENTRIES,
                          'max_paths': scheduler.UNIT_ENTRIES}
        return original_retire(owner, **kwargs, dispose=record_dispose)

    def record_bind(value, source, **kwargs):
        assert kwargs.get('operation_lease') is not None
        assert kwargs.get('select_baseline') is False
        kwargs['operation_lease'].validate(fixture.repository)
        result = original_bind(value, source, **kwargs)
        fixture.bindings.append(result)
        return result

    def forbidden_init(self, repository, kit, control, *, limits=None,
                       cancel=None, fault=None, inherited_fds=()):
        # Assembly inspects this signature for inherited lease support.
        pytest.fail('native repository constructor forbidden')

    def forbidden_effect(*args, **kwargs):
        pytest.fail('native/process/physical disposal forbidden')

    # Restore all guards before tmp_path teardown; no irreversible audit hooks.
    with monkeypatch.context() as guard:
        guard.setattr(payload_scratch.PayloadScratch, 'retire', record_retire)
        guard.setattr(backup_repository, 'bind', record_bind)
        guard.setattr(Repository, '__init__', forbidden_init)
        guard.setattr(subprocess, 'Popen', forbidden_effect)
        guard.setattr(os, 'system', forbidden_effect)
        guard.setattr(os, 'unlink', forbidden_effect)
        guard.setattr(os, 'remove', forbidden_effect)
        guard.setattr(os, 'rmdir', forbidden_effect)
        guard.setattr(scheduler, 'UNIT_ENTRIES', 1)
        guard.setattr(scheduler, 'UNIT_SECONDS', 1)
        yield fixture


def _installed(fixture):
    _, accepted = backup_operator.configuration(fixture.config_path)
    assert 'repository_id' not in accepted['backend']
    actual = scheduler.installed_configuration(fixture.source, fixture.config_path)
    assert actual == accepted
    return actual


def _batch(fixture, unit, repository_id='a' * 64, *, receipt=True):
    work = fixture.control / ('batch-' + unit)
    work.mkdir()
    data = b'independent planted batch bytes'
    # Foreign fixtures stay internally consistent so downstream receipt checks
    # cannot conceal a missing comparison with configured repository identity.
    intent = {'contract_version': 'LatticeRepositoryBatch/1.0',
              'repository_id': repository_id, 'unit': unit, 'purpose': 'regression',
              'files': {'data': {'sha256': sha(data), 'size': len(data)}}}
    binding = {'repository_id': repository_id, 'unit': unit,
               'intent_sha256': sha(canonical_bytes(intent))}
    scope = 'batch-' + binding['intent_sha256']
    _write(work / 'intent.json', intent)
    with operation(fixture.repository) as lease, closing(payload_scratch.PayloadScratch(
            fixture.repository, fixture.control, scope, binding, lease)) as owner:
        stage = work / 'stage'
        assert owner.claim(stage, 'stage')
        stage.mkdir()
        owner.created(stage)
        (stage / 'data').write_bytes(data)
        owner.ready(stage)
    if receipt:
        _write(work / 'receipt.json', {
            'contract_version': 'LatticeRepositoryAdmission/1.0',
            'repository_id': repository_id, 'intent_sha256': binding['intent_sha256'],
            'files': intent['files'], 'snapshot': 'c' * 64, 'verified_epoch': 1,
            'basis': 'independent logical admission readback; native dedup never waives readback'})
    return scope, stage


def _advance(fixture, config, after=''):
    result = scheduler.advance(config, after)
    fixture.opportunities.append(result)
    return result


def test_real_configuration_bounded_batch_completion(batch_configuration):
    fixture = batch_configuration
    config = _installed(fixture)
    _, stage = _batch(fixture, 'accepted')
    after = ''
    # One planted file with one-entry opportunities needs three visits and idle;
    # this finite ceiling allows frontier bookkeeping without an unbounded drain.
    for _ in range(8):
        result = _advance(fixture, config, after)
        after = result.get('scope', after)
        assert result['state'] != 'failed', result
        if result['state'] == 'idle':
            break
    assert result['state'] == 'idle', fixture.opportunities
    assert any(item.get('progress', {}).get('state') == 'retired'
               for item in fixture.opportunities)
    assert [item['path'] for item in fixture.dispositions] == [str(stage / 'data')]
    assert (stage / 'data').read_bytes() == b'independent planted batch bytes'
    assert (stage.parent / 'intent.json').exists()
    assert (stage.parent / 'receipt.json').exists()
    assert fixture.bindings
    assert all(item['repository_id'] == 'a' * 64 and item['baseline'] is None
               for item in fixture.bindings)


def test_foreign_repository_receipt_refuses_then_rotates(batch_configuration):
    fixture = batch_configuration
    config = _installed(fixture)
    bad, stage = _batch(fixture, 'foreign', 'b' * 64)
    result = _advance(fixture, config)
    assert result['scope'] == bad
    assert result['state'] == 'failed', result
    assert 'retirement admission repository differs' in result['progress']['error']
    assert fixture.dispositions == []
    good, _ = _batch(fixture, 'healthy')
    result = _advance(fixture, config, after=bad)
    assert result['scope'] == good
    assert result['state'] != 'failed', result
    assert (stage / 'data').exists()


def test_changed_configured_kit_identity_refuses(batch_configuration):
    fixture = batch_configuration
    config = _installed(fixture)
    _batch(fixture, 'kitmismatch')
    recovery = strict_json_loads((fixture.kit / 'recovery.json').read_bytes())
    recovery['repository_id'] = 'b' * 64
    _write(fixture.kit / 'recovery.json', recovery)
    result = _advance(fixture, config)
    assert result['state'] == 'failed', result
    assert 'retirement admission repository differs' in result['progress']['error']
    assert fixture.dispositions == []


def test_changed_recovery_binary_refuses(batch_configuration):
    fixture = batch_configuration
    config = _installed(fixture)
    _batch(fixture, 'binarymismatch')
    (fixture.kit / 'restic').write_bytes(b'changed binary identity')
    result = _advance(fixture, config)
    assert result['state'] == 'failed', result
    assert 'repository recovery binary changed' in result['progress']['error']
    assert fixture.dispositions == []


def test_missing_success_receipt_retains_payload(batch_configuration):
    fixture = batch_configuration
    config = _installed(fixture)
    _batch(fixture, 'unqualified', receipt=False)
    result = _advance(fixture, config)
    assert result['state'] != 'failed', result
    assert result['progress']['state'] == 'awaiting-success', result
    assert fixture.dispositions == []


def test_explicit_configuration_source_equality(batch_configuration):
    fixture = batch_configuration
    _installed(fixture)
    with pytest.raises(ValueError, match='source differs'):
        scheduler.installed_configuration(fixture.home / 'foreign-source', fixture.config_path)
    assert fixture.dispositions == []


def test_schema_rejects_handcrafted_repository_id(batch_configuration):
    fixture = batch_configuration
    fixture.config['backend']['repository_id'] = 'a' * 64
    _write(fixture.config_path, fixture.config)
    with pytest.raises(ValueError, match='repository backend fields differ'):
        backup_operator.configuration(fixture.config_path)


def test_live_repository_owner_defers_opportunity(batch_configuration):
    fixture = batch_configuration
    config = _installed(fixture)
    _batch(fixture, 'contended')
    with operation(fixture.repository):
        result = _advance(fixture, config)
    assert result['state'] == 'contended', result
    assert fixture.bindings == []
    assert fixture.dispositions == []
