"""Explicit guardian adapters for Repository and native-retirement recovery.

The surrounding owner supplies the foreground guardian, worker exclusion and
policy readings. Ordinary operations keep their existing separate-session route.
No saved PID is signal authority and no helper starts a guardian implicitly.
"""
import json
import os
from pathlib import Path

from .native_settlement import canonical, digest, publish_bytes, read_retirement


class NativeCommand:
    """A single durable intent joined to the exact Popen and closed outputs."""
    def __init__(self, ledger, repository, control, home, arguments):
        if Path(repository) != ledger.repository or ledger.native_guardian is None:
            raise OSError('explicit native guardian route required')
        self.ledger, self.home = ledger, Path(home)
        self.process = None
        scopes = []
        if arguments[0] == 'restore':
            try:
                target = Path(arguments[arguments.index('--target')+1])
            except (ValueError, IndexError) as error:
                raise OSError('restore requires exact accounted target') from error
            ledger.domain(target)
            scopes.append(target)
        self.intent = ledger.native_intent(self.home,
            command={'arguments': list(arguments)}, scopes=scopes)

    def pass_fds(self):
        # Revalidate at dispatch, preserving the runner's other reservation,
        # source and catalog descriptors rather than replacing its descriptor set.
        return (self.ledger.lease.validate(self.ledger.repository),)

    def started(self, process):
        if self.process is not None:
            raise OSError('native intent already has a process')
        self.process = process
        self.ledger.native_started(process.pid, self.home,
            pgid=os.getpgid(process.pid), intent=self.intent)

    def finish(self, process):
        if process is not self.process or type(process.returncode) is not int:
            raise OSError('native finish requires the exact reaped process')
        self.ledger.native_finished(process.pid, self.home, returncode=process.returncode)

    def completed(self, handles):
        if self.process is None:
            return  # Failed Popen leaves its durable intent for final settlement.
        self.ledger.native_completed(self.process.pid, self.home,
            intent=self.intent, handles=handles)


def settle_native(ledger, takeover, *, guardian, context, final_check):
    """Retire through the accepted exact fresh-EX preimage, then acknowledge.

    The caller owns worker exclusion and the newly acquired repository lease.
    It must close predecessor descriptions before freezing `takeover`; an
    inherited description cannot mint the ledger's snapshot authority.
    """
    if ledger.home != Path(context['ledger_home']):
        raise OSError('settlement ledger differs from exact context')
    raw = ledger.reconcile_native(takeover, attempt_id=takeover['attempt_id'],
        guardian=guardian, final_check=final_check, settlement_context=context)
    record = json.loads(raw)
    publish_bytes(context['receipt'], record['acknowledgment_utf8'].encode('utf-8'))
    return {'settlement_id': guardian['settlement_id'],
            'acquisition': takeover['acquisition'], 'record_sha256': digest(raw),
            'context_sha256': digest(canonical(context))}


def recover_native_acknowledgment(home, lease, repository, *, settlement_id,
                                  acquisition, record_sha256, execution,
                                  baseline, context_sha256, receipt):
    """Reproduce stored bytes only; do not sample, reconcile or replay commands.

    The invoking owner's admission/exclusion rules remain its responsibility.
    Historical exact executable review is an import-consumer rule, not a new
    requirement imposed on ordinary production backup operations.
    """
    record, raw = read_retirement(home, lease, repository,
        settlement_id=settlement_id, acquisition=acquisition,
        record_sha256=record_sha256)
    body = record['body']
    if (body['execution'] != execution or body['baseline'] != baseline
            or digest(canonical(body['context'])) != context_sha256
            or body['context']['receipt'] != str(receipt)):
        raise OSError('acknowledgment exact predecessor context differs')
    stored = record['acknowledgment_utf8'].encode('utf-8')
    publication = publish_bytes(receipt, stored)
    return {'state': 'acknowledged', 'publication': publication,
            'acknowledgment_sha256': digest(stored),
            'retirement_record_sha256': digest(raw)}
