"""Parent-only real Restic qualification; never selected by source checks."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path

import pytest

from test_protected_integrity import assembled
from lattice import backup_integrity, backup_operator
from lattice.repository_checkpoint import Checkpoints
from lattice.repository_verification import scrub_state
from lattice.snapshot_repository import Repository, RepositoryLimits, identity


def populated_directory(tmp_path_factory):
    # Numbered pytest directories also create a "current" symlink. This one
    # explicit native case owns a fresh evidence home whose entire tree is
    # measured; keep that tree plain rather than exempting an alias from it.
    return tmp_path_factory.mktemp('populated-integrity', numbered=False)


def test_real_populated_protected_integrity(tmp_path_factory, monkeypatch):
    tmp_path = populated_directory(tmp_path_factory)
    binary = Path(os.environ['LATTICE_QUALIFICATION_RESTIC']).resolve(strict=True)
    expected_binary = os.environ['LATTICE_QUALIFICATION_RESTIC_SHA256']
    assert hashlib.sha256(binary.read_bytes()).hexdigest() == expected_binary
    targets = set()
    seed_receipts = {}
    limits = RepositoryLimits(command_seconds=10, min_free_bytes=1)
    from populated_integrity_runner import preparation

    def populate(paths):
        root = paths['repository'].parent
        with preparation(root) as parent_fd:
            repo = Repository.initialize(root/'native-repository', root/'native-kit', root/'native-control',
                binary=binary, limits=limits, inherited_fds=(parent_fd,))
            payload = root/'payload'
            payload.write_bytes(b'12345678')
            for unit in ('first', 'second'):
                receipt = repo.admit(unit, {'payload': (payload, *identity(payload))})
                seed_receipts[unit] = receipt
                targets.add(receipt['snapshot'])
            assert len(targets) == 2, 'seed admissions did not produce distinct snapshots'
            paths.update(repository=repo.path, kit=repo.kit, control=repo.control)
    reads = []
    original = Repository.read_batch
    def observe(self, snapshot, **kwargs):
        if snapshot in targets:
            reads.append(snapshot)
        return original(self, snapshot, **kwargs)
    monkeypatch.setattr(Repository, 'read_batch', observe)
    with assembled(tmp_path, monkeypatch, prepare=populate, max_bytes=8) as (s, config, catalog, monitor):
        # Two bounded opportunities plus independent journal reconstruction.
        # The component's per-opportunity and native-command limits stay exact.
        import time
        monitor.job.deadline = time.monotonic() + 120
        command = ['integrity', '--config', str(tmp_path/'operator.json'), '--lease-fd', str(s.fd)]
        assert backup_operator.main(command) == 0
        first = backup_integrity.status(config)
        assert first['state'] == 'complete'
        assert first['coverage']['population_bytes'] == 16
        assert first['coverage']['checked_bytes'] == 8
        assert first['coverage']['remaining_initial_coverage_bytes'] == 8
        assert len(reads) == 1 and reads[0] in targets, 'first opportunity must read exactly one target'
        assert backup_operator.main(command) == 0
        second = backup_integrity.status(config)
        assert second['coverage']['checked_bytes'] == 16
        assert second['coverage']['remaining_initial_coverage_bytes'] == 0
        assert len(reads) == 2 and set(reads) == targets, 'completed target replayed or omitted'
        # The native journal is reconstructed from real immutable snapshots,
        # independently of the scheduled status pointer's coverage claims.
        from lattice.allocation_retirement import route_coverage
        from lattice.protected_integrity import IntegrityCoverage
        with route_coverage(IntegrityCoverage(config, monitor, (s.fd,))):
            repo = Repository(s.paths['repository'], s.paths['kit'], s.paths['control'], limits=limits, inherited_fds=(s.fd,))
            with closing(Checkpoints(repo)) as store:
                journal = scrub_state(store)
        assert not journal['pending'] and len(journal['resolved']) == 2
        assert {v['snapshot'] for v in journal['resolved'].values()} == targets
        assert all(v['outcome'] == 'success' for v in journal['resolved'].values())
        retirement = json.loads((s.paths['control']/'admission-retirement.json').read_bytes())
        assert retirement['state'] == 'retired'
        # The pointer is meaningful only with this scope's exact admission.
        import sqlite3
        from lattice.canonical import canonical_bytes
        with closing(sqlite3.connect(s.paths['control']/'payload-scratch.sqlite3')) as db:
            binding_raw, authority_raw = db.execute('SELECT binding,authority FROM scopes WHERE id=?', (retirement['scope'],)).fetchone()
            binding, authority = json.loads(binding_raw), json.loads(authority_raw)
            receipt = json.loads((s.paths['control']/('batch-'+binding['unit'])/'receipt.json').read_bytes())
            assert retirement['scope'] == 'batch-'+binding['intent_sha256']
            assert authority['outcome'] == 'success' and authority['binding'] == binding
            assert authority['snapshot'] == receipt['snapshot']
            assert authority['receipt_sha256'] == hashlib.sha256(canonical_bytes(receipt)).hexdigest()
            assert receipt['intent_sha256'] == binding['intent_sha256']
            assert receipt['repository_id'] == binding['repository_id'] == repo.repository_id
            assert not db.execute('SELECT 1 FROM paths WHERE scope=? AND done=0', (retirement['scope'],)).fetchone()
            assert not db.execute('SELECT 1 FROM roots WHERE scope=? AND (ready=0 OR planned=0)', (retirement['scope'],)).fetchone()
        budget = json.loads((tmp_path/'integrity-admission.json').read_bytes())['allocation_budget']
        assert monitor.job.max_spool_bytes == budget['retained_bytes'] + budget['growth_bytes']
        assert budget['growth_bytes'] == config['integrity']['reservation_bytes']
        assert catalog.growth_budget == budget['growth_bytes']
        assert catalog.positive_growth_bytes <= budget['growth_bytes']
        growth_rows = list(catalog.db.execute('SELECT amount FROM growth'))
        anonymous_highwater = int(catalog.get('sa:anonymous_highwater') or 0)
        assert catalog.positive_growth_bytes == sum(row[0] for row in growth_rows) + anonymous_highwater
        inode_bases = list(catalog.db.execute('SELECT dev,ino,birth,amount FROM inode_bases ORDER BY dev,ino,birth'))
        assert inode_bases, 'admission inode bases absent'
        records = list(s.paths['control'].glob('native-*/settlement.json'))
        assert records and all(json.loads(p.read_bytes())['settled'] for p in records)
        (tmp_path/'independent-oracle.json').write_text(json.dumps(dict(
            binary_sha256=expected_binary, seed_receipts=seed_receipts, targets=sorted(targets), reads=reads,
            allocation_budget=budget, positive_growth_bytes=catalog.positive_growth_bytes, inode_bases=inode_bases,
            growth_maxima=growth_rows, anonymous_highwater=anonymous_highwater, retirement_binding=binding, retirement_authority=authority,
            journal=journal, first=first, second=second, retirement=retirement), sort_keys=True))
