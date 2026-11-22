"""Finish native application recovery using the existing fused custody audit."""
from contextlib import contextmanager
import hashlib

from .backup4_catalogue import _digest, _exact, _get
from .backup4_stream import (
    _archive_journal_input, _archive_journal_summary, _archive_receipt_binding,
    _check_archive_journal_roster, _check_archive_namespace_proof, _pinned_verified_database,
    archive_cas_scope, archive_journal_census, archive_journal_plans, assess_required_blobs,
    assess_staged_journal, native_archive_application_input,
)
from .canonical import canonical_bytes
from .snapshot_index import DEFAULT_LIMITS

_STATES = ('ordinary', 'initializer', 'terminal', 'historical')


def _bound_assessor(payload, verifier_sha256):
    binding = {'planSha256': payload.proof['planSha256'], 'verifierSha256': verifier_sha256}
    if payload.proof.get('journalAssessorSha256') != hashlib.sha256(canonical_bytes(binding) + b'\n').hexdigest():
        raise OSError('completed custody audit binds a different application assessor')


def _final_journals(session, batches, input_sha256, max_bytes, max_files, limits):
    expected = archive_journal_plans(session.members, max_bytes=max_bytes, max_files=max_files, limits=limits)
    receipt = _archive_receipt_binding(session)
    for batch in batches:
        custody = batch['custody']
        plans, verdicts = custody['plans'], batch['journals']
        if (custody['contract'] != 'CustodyBackup4JournalBatch/1'
                or any(custody.get(key) != value for key, value in receipt.items())
                or not plans or len(plans) != len(verdicts)):
            raise OSError('settled journal batch belongs to another receipt or plan')
        for plan, verdict in zip(plans, verdicts, strict=True):
            exact = next(expected, None)
            if exact is None or canonical_bytes(plan) != canonical_bytes(exact):
                raise OSError('settled journal batches differ from the complete canonical plan')
            state = verdict.get('journal_state')
            provisional = {key: exact[key] for key in ('ordinal', 'journal', 'file_count', 'byte_count')}
            if (state not in _STATES or canonical_bytes(verdict) != canonical_bytes({
                    'proof_scope': 'journal-only', 'journal_state': state, **provisional})):
                raise OSError('settled journal verdict differs from its exact plan')
            yield {'contract_version': 'LatticeArchiveJournalCheck/1.0', 'input_sha256': input_sha256,
                   **exact, 'journal_state': state}
    if next(expected, None) is not None:
        raise OSError('settled journal batches omit the canonical plan suffix')


def _promote_journals(session, payload, archive_sha256, verifier_sha256, max_bytes, max_files, limits,
                      admitted_prefix, admit_journal):
    identity = _archive_journal_input(session.members, archive_sha256, verifier_sha256, max_bytes, max_files, limits)
    # The accepted audit owns the bounded journal batches. Validate all their
    # outcomes and the existing checkpoint prefix before any final admission.
    final = tuple(_final_journals(session, payload.journal_batches, identity, max_bytes, max_files, limits))
    resumed = 0
    for old in admitted_prefix:
        if resumed == len(final) or canonical_bytes(old) != canonical_bytes(final[resumed]):
            raise OSError('admitted journal prefix differs from the completed fused audit')
        resumed += 1
    for outcome in final[resumed:]:
        admit_journal(dict(outcome))
    return _archive_journal_summary(final)


def assess_fused_archive_application(
    session, image, namespace, journal_namespace, workspace, *, run_audit, admission,
    verifier_sha256, max_bytes, max_files, cas_workspace_bytes, admit_journal,
    admitted_prefix=(), limits=DEFAULT_LIMITS,
):
    """Assess one verified image and settle native checkpoints after complete custody coverage.

    The existing custody operation supplies run_audit(plans=..., verifier_sha256=...,
    open_assessor=...). It owns the exact read plan, resumable byte admission and
    provisional journals; C supplies its pinned SQL/ancestry checks and the
    final journal outcomes. Keep the archive, catalogue and workspace leases
    open through return.
    """
    catalogue = session.members
    if not session.active or catalogue is None or not _digest(verifier_sha256) or not callable(admit_journal):
        raise ValueError('fused recovery requires the exact archive, verifier and journal admission')
    if type(max_bytes) is not int or max_bytes < 0 or type(max_files) is not int or not 1 <= max_files <= 4096:
        raise ValueError('finite per-journal byte and file caps required')
    if type(cas_workspace_bytes) is not int or cas_workspace_bytes < 0:
        raise ValueError('finite archive CAS workspace byte cap required')
    _check_archive_namespace_proof(session, namespace)
    workspace = _exact(workspace)
    _check_archive_journal_roster(catalogue, journal_namespace, workspace, max_bytes, max_files, limits)
    snapshot_sha256 = _get(catalogue, 'intent')['binding']['controls']['snapshot.json']['sha256']
    with _pinned_verified_database(catalogue, image, limits=limits) as (connection, database, check_image):
        blobs = None
        prefix_proof = None

        @contextmanager
        def semantic_scope(observations):
            nonlocal blobs
            with archive_cas_scope(catalogue, session.open_member, observations.observed_identity,
                                   workspace, admission=admission, max_workspace_bytes=cas_workspace_bytes) as cas:
                native_blobs = assess_required_blobs(connection, catalogue, cas, workspace, limits=limits)
                with archive_journal_census(connection, catalogue, session.open_member, cas, workspace, limits=limits) as (census, historical):
                    def assess_staged(stage, plans):
                        return [{'ordinal': plan['ordinal'], **assess_staged_journal(
                            catalogue, plan['journal'], stage, journal_census=census, ancestry_checked=historical,
                            max_bytes=max_bytes, max_files=max_files, limits=limits,
                        )} for plan in plans]
                    yield assess_staged
                check_image()
            blobs = native_blobs

        @contextmanager
        def open_assessor(original_cas):
            nonlocal prefix_proof
            proof = original_cas.proof
            archive = {**_archive_receipt_binding(session), 'archiveRoot': str(session.original_root),
                       'catalogueSha256': session.descriptor['catalogue']['sha256']}
            accepted = proof.get('acceptedUnitSha256')
            if (proof.get('contract') != 'CustodyBackup4PayloadCoverage/1'
                    or proof.get('scope') != 'all-original-cas-blobs' or proof.get('archive') != archive
                    or not _digest(proof.get('planSha256')) or not isinstance(accepted, list)
                    or not accepted or not all(_digest(digest) for digest in accepted)):
                raise OSError('custody CAS prefix differs from the active archive')
            prefix_proof = (proof['planSha256'], tuple(accepted))
            with semantic_scope(original_cas) as staged:
                yield staged

        plans = archive_journal_plans(catalogue, max_bytes=max_bytes, max_files=max_files, limits=limits)
        payload = run_audit(plans=plans, verifier_sha256=verifier_sha256, open_assessor=open_assessor)
        archive_sha256 = native_archive_application_input(session, namespace, payload.proof)
        _bound_assessor(payload, verifier_sha256)
        if prefix_proof is not None:
            prefix_plan, accepted = prefix_proof
            if (payload.proof['planSha256'], tuple(payload.proof['acceptedUnitSha256'][:len(accepted)])) != (prefix_plan, accepted):
                raise OSError('complete custody audit differs from its settled CAS prefix')
        if blobs is None:
            # A completed custody record can be reused without opening its
            # observer. Restore the local SQL/ancestry report without rereading
            # the accepted raw payload or journals.
            with semantic_scope(payload):
                pass

        def guarded_admission(outcome):
            check_image()
            admit_journal(outcome)

        model_runs, journal_digest = _promote_journals(
            session, payload, archive_sha256, verifier_sha256, max_bytes, max_files, limits,
            admitted_prefix, guarded_admission,
        )
    return {'proof_scope': 'application-semantics-only', 'snapshot_sha256': snapshot_sha256,
            'archive_input_sha256': archive_sha256, 'verifier_sha256': verifier_sha256,
            'database': database, 'required_blobs': blobs, 'model_runs': model_runs,
            'journal_results_sha256': journal_digest}
