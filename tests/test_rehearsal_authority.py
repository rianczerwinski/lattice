"""Actual default rehearsal and canonical subprocess publication share initialization."""
from contextlib import closing
from collections import Counter
import json
import shutil
import sqlite3

import pytest

from lattice import LatticeStore, LatticeConfig
from lattice.maintenance import Maintenance
from lattice.migration_permit import Preservation
from lattice.runtime_attestation import tree_inventory
from lattice.snapshot import temporary_restored_snapshot
from ops import install
from test_migration_permit import candidate, setup, snapshot
from test_installer_publication import Endpoint, publication_seams
from test_maintenance_lifecycle import freeze


def add_candidate_profile(target):
    path = target/'package/lattice/execution/adapters.py'
    source = path.read_text()
    assert '"gpt-5.5")' in source
    path.write_text(source.replace('"gpt-5.5")', '"gpt-5.5", "gpt-5.7-sol")'))
    shutil.copytree(install.SOURCE_ROOT/'workflow_packs', target/'package/lattice/workflow_packs')
    manifest = json.loads((target/'runtime.json').read_bytes())
    manifest['source_trees']['lattice'] = tree_inventory(target/'package/lattice')
    (target/'runtime.json').write_text(json.dumps(manifest))


def file_hashes(root):
    return {str(p.relative_to(root)): install.exact_sha256(p) for p in root.rglob('*') if p.is_file()}


@pytest.mark.parametrize('online', [False, True])
def test_default_frozen17_rehearsal_then_actual_publication(lattice_env, candidate, monkeypatch, tmp_path, online):
    env, target = lattice_env, candidate
    root = env['config'].data_root
    monkeypatch.setenv('PYTHONPATH', str(install.SOURCE_ROOT))
    original_profiles = install.candidate_provider_profile_catalog(target)
    population = lambda values: Counter((p['provider_code'], p['harness'], p['model_code']) for p in values)
    original_population = population(original_profiles.values())
    # The planted model joins the same provider definitions as its adjacent
    # seed model, including any admitted transport/operator variants.
    variants = original_population[('openai', 'codex', 'gpt-5.5')]
    assert variants > 0
    add_candidate_profile(target)
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', root)
    monkeypatch.setattr(install, 'AXISVI_ROOT', tmp_path/'axis')
    monkeypatch.setattr(install, 'installed_runtime_version', lambda _: '0.3.1')
    from scheduled_fixture import prepare_schedule
    prepare_schedule(target, root, tmp_path/'scheduler')
    _prior, actions = publication_seams(monkeypatch, target)
    client = Endpoint(env['store'], target)
    monkeypatch.setattr(install, 'installer_maintenance_client', lambda: client)
    captured = []
    def capture():
        assert Maintenance(env['store']).status()['phase'] == 'frozen'
        from lattice.snapshot import create_online_snapshot
        saved = create_online_snapshot(root, reason='frozen17-rehearsal') if online else snapshot(root)
        captured.append(saved)
        return saved
    monkeypatch.setattr(install, 'backup_before_upgrade', capture)
    verified = []
    def verify(runtime, saved):
        baseline = Preservation(tmp_path/'source-originals.sqlite3').capture(root)
        immutable = file_hashes(saved)
        status = Maintenance(env['store']).status()
        profiles = install.candidate_provider_profile_catalog(runtime)
        # Catalog membership participates in profile identity. Adding a model
        # may change existing IDs; compare the planted model population here.
        assert population(profiles.values()) == original_population + Counter({('openai', 'codex', 'gpt-5.7-sol'): variants})
        install.default_candidate_verification(runtime, saved)
        baseline.verify(root, catalog={})
        assert file_hashes(saved) == immutable
        assert Maintenance(env['store']).status() == status
        assert not actions
        verified.append((baseline, immutable, saved, profiles))
    install.perform_upgrade(target, rollback_snapshot=None, verify_candidate=verify, before_cutover=lambda: None)
    assert len(verified) == len(captured) == 1
    baseline, immutable, saved, profiles = verified[0]
    assert file_hashes(saved) == immutable
    baseline.verify(root, catalog=profiles)
    # A release is the installer's explicit lifecycle transition, after outcome verification.
    assert Maintenance(env['store']).status()['phase'] == 'serving'
    with closing(sqlite3.connect(root/'lattice.sqlite3')) as db:
        assert db.execute("SELECT count(*) FROM provider_profiles WHERE model_code='gpt-5.7-sol'").fetchone()[0] == variants
    outcomes = list((root/'acceptance/canonical-migrations').glob('*/outcome.json'))
    assert len(outcomes) == 1
    assert json.loads(outcomes[0].read_bytes())['proof'] == 'actual-canonical-rows-prefixes-catalog-and-independent-ledger'
    assert any(a[0] == 'start' for a in actions)
    # Independent parent verification ran before release appended lifecycle history.
    assert [r['action'] for r in client.requests] == ['drain','freeze','release']


@pytest.mark.parametrize('fault', ['meaningful-write', 'destination', 'canonical-contract'])
def test_rehearsal_rejects_source_drift_and_authority_misbinding(setup, monkeypatch, tmp_path, fault):
    env, target = setup
    freeze(env['store'], 'frozen')
    saved = snapshot(env['config'].data_root)
    source_status = Maintenance(env['store']).status()
    immutable = file_hashes(saved)
    with temporary_restored_snapshot(saved) as root:
        with closing(sqlite3.connect(root/'lattice.sqlite3')) as db:
            counts = {name: db.execute('SELECT count(*) FROM '+name).fetchone()[0] for name in ('events','provider_profiles','schema_migrations')}
        original = install.CutoverIdentity.__init__
        if fault == 'meaningful-write':
            def changed(self, database):
                original(self, database)
                # Real committed work, even when subsequently restored, invalidates the retained sentinel.
                access = object.__new__(LatticeStore)
                access.config = LatticeConfig(data_root=root, axisvi_root=None)
                with access._connect(set_journal_mode=False) as db:
                    db.create_function('lattice_replaying', 0, lambda: 1)
                    db.execute("UPDATE projects SET title='unaccepted destination work'")
                    db.commit()
            monkeypatch.setattr(install.CutoverIdentity, '__init__', changed)
        else:
            import lattice.migration_permit as permits
            identity = permits.destination_identity
            if fault == 'destination':
                monkeypatch.setattr(permits, 'destination_identity', lambda path: {**identity(path), 'root_inode': -1})
            else:
                receive = permits.receive_permit_message
                def wrong_contract(*args):
                    value = json.loads(receive(*args))
                    value['contract'] = 'LatticeMigrationReuse/1.0'
                    return json.dumps(value).encode()+b'\n'
                monkeypatch.setattr(permits, 'receive_permit_message', wrong_contract)
        with pytest.raises((OSError, RuntimeError), match='changed during online qualification|binding differs|token changed'):
            install.rehearse_candidate_initialization(target, saved, root, tmp_path/'refusal')
        with closing(sqlite3.connect(root/'lattice.sqlite3')) as db:
            assert {name: db.execute('SELECT count(*) FROM '+name).fetchone()[0] for name in counts} == counts
    assert Maintenance(env['store']).status() == source_status
    assert file_hashes(saved) == immutable


def test_ordinary_foreign_hold_still_refuses_profile_initialization(setup, tmp_path):
    env, target = setup
    freeze(env['store'], 'frozen')
    saved = snapshot(env['config'].data_root)
    with temporary_restored_snapshot(saved) as root:
        original = Preservation(tmp_path/'ordinary-originals.sqlite3').capture(root)
        # Source code changes force explicit initialization; ordinary open remains inspection only.
        add_candidate_profile(target)
        import subprocess
        result = subprocess.run([str(target/'.venv/bin/python'), '-I', '-c',
            'import sys;from pathlib import Path;from lattice import LatticeStore,LatticeConfig;'
            'LatticeStore(LatticeConfig(data_root=Path(sys.argv[1]),axisvi_root=None))', str(root)], cwd=target, capture_output=True)
        assert result.returncode != 0
        assert b'provider profile is not admitted' in result.stderr
        original.verify(root, catalog={})
