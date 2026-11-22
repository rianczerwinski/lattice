"""Provisional fused byte checks can only become native closed checkpoints."""
from contextlib import contextmanager
import hashlib
import io
from types import SimpleNamespace

import pytest

from conftest import completed_invocation
from lattice import diagnostics, snapshot
from lattice.backup4_catalogue import build_catalogue, open_catalogue, seal_catalogue
from lattice.backup4_fused_application import assess_fused_archive_application
from lattice.backup4_stream import assess_archive_application, decode_catalogued_database
from lattice.canonical import canonical_bytes
from lattice.snapshot_verification import ObservedRecoveryCAS
from test_backup4_stream import admitted
from test_unadmitted_journal_preservation import fail_before_checkpoint


@pytest.mark.parametrize('fault', [None, 'wrong-scope', 'late-close', 'wrong-assessor',
                                   'different-prefix', 'missing-suffix', 'wrong-ordinal'])
def test_fused_application_reuses_settled_native_outcomes(lattice_env, tmp_path, monkeypatch, fault):
    cfg = lattice_env['config']
    completed_invocation(lattice_env, 'Fused application input.', 'Opaque recovered output.')
    journals = [fail_before_checkpoint(lattice_env, monkeypatch)[1] for _ in range(2)]
    expected_state = diagnostics.assess_data_root(cfg.data_root)['state_digest']
    saved = snapshot.create_snapshot(cfg.data_root, reason='fused fixture', source_revision='synthetic',
                                     schema_version=None, state_digest=expected_state)
    native = diagnostics.assess_backup(saved)
    index = tmp_path / 'native-catalogue.sqlite'
    snapshot_sha256 = hashlib.sha256((saved / 'snapshot.json').read_bytes()).hexdigest()
    build_catalogue(saved, index, admission=admitted, expected_snapshot_sha256=snapshot_sha256, max_database_bytes=1024**2)
    descriptor = seal_catalogue(index)
    originals = {path.relative_to(saved).as_posix(): path.read_bytes()
                 for path in saved.rglob('*') if path.is_file()}
    observed = {key.rsplit('/', 1)[1]: (hashlib.sha256(value).hexdigest(), len(value))
                for key, value in originals.items() if key.startswith('blobs/')}
    stage = tmp_path / 'verified-batch'
    for key, value in originals.items():
        if key.startswith('model-runs/'):
            path = stage / key
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(value)
    cfg.data_root.rename(tmp_path / 'offline-original')
    count, size = len(originals), sum(map(len, originals.values()))
    aperture = {'snapshot': '1' * 64, 'repositoryId': '2' * 64, 'receiptSha256': '3' * 64, 'manifestSha256': '4' * 64}
    namespace = {**aperture, 'contract': 'CustodyBackup4ArchiveNamespace/1', 'scope': 'namespace-and-file-metadata-only',
                 'listingSha256': '5' * 64, 'directoryNamespaceSha256': '6' * 64,
                 'fileCount': count, 'logicalBytes': size, 'directoryCount': 4}
    archive = {**aperture, 'archiveRoot': str(saved), 'catalogueSha256': descriptor['catalogue']['sha256']}

    @contextmanager
    def archived(name):
        assert name == 'lattice.sqlite3.gz', 'application reread raw or journal bytes'
        yield io.BytesIO(originals[name])

    receipts = []
    cached = None
    with open_catalogue(descriptor) as catalogue:
        session = SimpleNamespace(active=True, members=catalogue, original_root=saved, descriptor=descriptor,
                                  seal={'original': {'fileCount': count, 'logicalBytes': size, 'directoryCount': 4}},
                                  namespace={'sha256': '6' * 64}, scope=SimpleNamespace(repository_id='2' * 64),
                                  snapshot='1' * 64, receipt_digest='3' * 64, manifest_digest='4' * 64,
                                  open_member=archived)
        image = tmp_path / 'recovered.sqlite'
        decode_catalogued_database(catalogue, archived, image, admission=admitted)

        def run_audit(*, plans, verifier_sha256, open_assessor):
            nonlocal cached
            plans = list(plans)
            prefix = {'contract': 'CustodyBackup4PayloadCoverage/1', 'scope': 'all-original-cas-blobs',
                      'archive': archive, 'planSha256': '7' * 64, 'acceptedUnitSha256': ['8' * 64]}
            original_cas = SimpleNamespace(proof=prefix, observed_identity=observed.get)
            if fault == 'wrong-scope':
                prefix['scope'] = 'partial'
            with open_assessor(original_cas) as read_stage:
                values = read_stage(stage, plans)
                assert receipts == []
                if fault == 'late-close':
                    raise OSError('fused scope did not settle')
            accepted = ['9' * 64 if fault == 'different-prefix' else '8' * 64, 'a' * 64]
            binding = {'planSha256': '7' * 64, 'verifierSha256': verifier_sha256}
            assessor = hashlib.sha256(canonical_bytes(binding) + b'\n').hexdigest()
            proof = {**prefix, 'scope': 'all-original-file-bytes', 'acceptedUnitSha256': accepted,
                     'fileCount': count, 'logicalBytes': size,
                     'journalAssessorSha256': 'b' * 64 if fault == 'wrong-assessor' else assessor}
            if fault == 'wrong-ordinal':
                values[0]['ordinal'] = False
            elif fault == 'missing-suffix':
                plans, values = plans[:-1], values[:-1]
            custody = {**aperture, 'contract': 'CustodyBackup4JournalBatch/1', 'plans': plans}
            cached = SimpleNamespace(proof=proof, observed_identity=observed.get,
                                     journal_batches=[{'custody': custody, 'journals': values}])
            return cached

        parameters = dict(admission=admitted, verifier_sha256='c' * 64, max_bytes=1024**2,
                          max_files=32, cas_workspace_bytes=1024**2, admit_journal=receipts.append)

        def recover(audit, **extra):
            return assess_fused_archive_application(
                session, image, namespace, [item.root.name for item in journals], tmp_path,
                run_audit=audit, **parameters, **extra,
            )

        if fault is not None:
            reason = {'wrong-scope': 'CAS prefix differs', 'late-close': 'did not settle',
                      'wrong-assessor': 'different application assessor', 'different-prefix': 'settled CAS prefix',
                      'missing-suffix': 'canonical plan suffix', 'wrong-ordinal': 'verdict differs'}[fault]
            with pytest.raises(OSError, match=reason):
                recover(run_audit)
            assert receipts == []
        else:
            result = recover(run_audit)
            assert result['database']['state_digest'] == native['state_digest']
            assert result['model_runs'] == native['model_runs']
            assert result['required_blobs']['referenced_blob_count'] == native['referenced_blob_count']
            assert [value['ordinal'] for value in receipts] == [0, 1]
            assert all(value['journal_state'] == 'initializer' for value in receipts)
            @contextmanager
            def old_member(name):
                yield io.BytesIO(originals[name])

            independently_emitted = []
            direct = assess_archive_application(
                catalogue, image, old_member, ObservedRecoveryCAS(observed.get, lambda _: pytest.fail('opaque fixture')),
                tmp_path, admission=admitted, snapshot_sha256=snapshot_sha256,
                archive_input_sha256=result['archive_input_sha256'], verifier_sha256=parameters['verifier_sha256'],
                journal_namespace=[item.root.name for item in journals], max_bytes=1024**2, max_files=32,
                admit_journal=independently_emitted.append,
            )
            assert direct == result and independently_emitted == receipts
            first = receipts[0]
            receipts.clear()
            stage.rename(tmp_path / 'offline-stage')
            assert recover(lambda **_: cached, admitted_prefix=[first]) == result
            assert len(receipts) == 1 and receipts[0]['ordinal'] == 1
            receipts.clear()
            with pytest.raises(OSError, match='prefix differs'):
                recover(lambda **_: cached, admitted_prefix=[dict(first, ordinal=False)])
            assert receipts == []
