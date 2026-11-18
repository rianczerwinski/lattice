"""Populated publication controls, using the real shared monitor and atomic route."""
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from test_protected_integrity import assembled
from lattice.allocation_retirement import route_coverage
from lattice.protected_integrity import IntegrityCoverage
from lattice.snapshot_repository import atomic, admission_file_list, StagingBatch


def test_populated_admission_retirement_atomic(tmp_path, monkeypatch):
    with assembled(tmp_path, monkeypatch) as (s, config, catalog, monitor):
        coverage = IntegrityCoverage(config, monitor, (s.fd,))
        target = s.paths['control'] / 'admission-retirement.json'
        with route_coverage(coverage):
            atomic(target, {'scope': 'batch-' + 'b' * 64, 'state': 'retired'})
        assert json.loads(target.read_bytes())['state'] == 'retired'
        assert not list(target.parent.glob(target.name + '.*.tmp'))
        assert monitor.charge > 0
        for name in ('admission-retirement.json.extra', 'admission-retirement.json.bad.tmp',
                     'admission-retirement.json.' + 'f' * 31 + '.tmp'):
            denied = target.with_name(name)
            with route_coverage(coverage), pytest.raises(OSError, match='control slot'):
                atomic(denied, {'state': 'retired'})
            assert not denied.exists()


@pytest.mark.parametrize('purpose', ['scrub-intent', 'scrub', 'health'])
def test_populated_native_publication_argument_form(tmp_path, monkeypatch, purpose):
    with assembled(tmp_path, monkeypatch) as (s, config, catalog, monitor):
        from lattice.canonical import canonical_bytes
        import hashlib
        coverage = IntegrityCoverage(config, monitor, (s.fd,))
        work = s.paths['control'] / ('batch-scrubintent' + 'c' * 32)
        intent = dict(repository_id=coverage.repository_id, purpose=purpose,
                      files={'payload': dict(sha256='d' * 64, byte_count=8)})
        with route_coverage(coverage):
            coverage.begin('fixture', 'fixture', (work,), route='integrity.batch')
            work.mkdir()
            atomic(work / 'intent.json', intent)
            stage = work / 'stage'
            stage.mkdir()
            file_list = admission_file_list(work, intent, StagingBatch(work), coverage.check)
        tag = 'lattice-unit:' + hashlib.sha256(canonical_bytes(intent)).hexdigest()
        args = ['backup', '--json', '--no-scan', '--force', '--parent', '',
                '--read-concurrency', '1', '--tag', tag, '--tag',
                'lattice-purpose:' + purpose, '--files-from-raw', str(file_list.absolute())]
        repo = SimpleNamespace(path=coverage.repository, kit=coverage.kit,
                               control=coverage.control, repository_id=coverage.repository_id,
                               inherited_fds=(s.fd,))
        coverage.native_command(repo, args, cwd=stage)
        assert file_list.read_bytes() == b'payload\0batch.json\0'
        wrong = list(args)
        wrong[-1] = str(work / 'unbound.raw')
        with pytest.raises(OSError, match='arguments differ'):
            coverage.native_command(repo, wrong, cwd=stage)
