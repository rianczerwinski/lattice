"""Independent managed-attempt closure; never replays a capture command.

Normal outcome and recovered accounting are deliberately separate records. A
supervisor's verified zero-exit payload is a candidate, never success authority.
The supervisor seals its final disposition only after all its late checks.
"""
from .production_writer_boundary import retained_entry
import os
from pathlib import Path
import sys
import time

from .native_settlement import canonical, digest, source, publish_bytes

CONTRACT = 'LatticeBackupFinalization/1.0'


def stage_outcome(home, attempt_id, receipt, returncode):
    from .backup_repository import verify_receipt
    if type(returncode) is not int or returncode != 0:
        raise OSError('normal completion requires actual zero capture exit')
    request_ref, request = source(home/'request.json')
    attempt = home/'attempts'/attempt_id
    result_ref, actual = source(attempt/'result.json')
    if receipt != actual or receipt.get('job_id') != request['job_id']:
        raise OSError('normal completion payload identity differs')
    verify_receipt(request, receipt)
    validation_ref, validation = source(attempt/'independent-validation.json')
    if (validation.get('state') != 'complete'
            or validation.get('conclusion') != receipt.get('independent_validation')
            or receipt['independent_validation']['native_checkpoint_sha256'] != receipt['checkpoint_sha256']):
        raise OSError('normal completion independent payload validation differs')
    body = dict(contract_version=CONTRACT, attempt_id=attempt_id,
        request=request_ref, result=result_ref, validation=validation_ref,
        capture_returncode=returncode, outcome='verified-payload-awaiting-closure')
    publish_bytes(attempt/'completion-candidate.json', canonical(body))
    return body


def seal_supervisor_outcome(home, attempt_id, state):
    attempt = home/'attempts'/attempt_id
    # Do not turn a late accounting failure, cancellation or unknown exit into
    # the earlier successful child result. This seal follows ledger.close().
    candidate = attempt/'completion-candidate.json'
    body = dict(contract_version=CONTRACT, attempt_id=attempt_id,
        request=source(home/'request.json')[0], terminal=state,
        candidate=source(candidate)[0] if candidate.exists() else None)
    publish_bytes(attempt/'supervisor-outcome.json', canonical(body))
    return body


def normal_candidate(home, attempt_id):
    """Revalidate normal outcome without reconstructing a missing seal."""
    attempt = home/'attempts'/attempt_id
    try:
        _, outcome = source(attempt/'supervisor-outcome.json')
    except FileNotFoundError:
        return None
    if outcome.get('contract_version') != CONTRACT or outcome.get('attempt_id') != attempt_id:
        raise OSError('supervisor outcome attempt differs')
    if outcome['request'] != source(home/'request.json')[0]:
        raise OSError('supervisor outcome request differs')
    if (attempt/'cancel.json').exists():
        return None
    state = outcome['terminal']
    if (state.get('state') != 'finalizing' or state.get('returncode') != 0
            or state.get('failure') is not None):
        return None
    ref, candidate = source(attempt/'completion-candidate.json')
    if ref != outcome['candidate'] or candidate.get('attempt_id') != attempt_id:
        raise OSError('completion candidate differs from supervisor seal')
    if (candidate.get('contract_version') != CONTRACT or candidate.get('capture_returncode') != 0
            or candidate.get('outcome') != 'verified-payload-awaiting-closure'
            or candidate['request'] != outcome['request']):
        raise OSError('completion candidate outcome differs')
    for field, filename in [('result','result.json'), ('validation','independent-validation.json')]:
        if candidate[field] != source(attempt/filename)[0]:
            raise OSError('completion candidate '+field+' changed')
    from .backup_repository import verify_receipt
    request = source(home/'request.json')[1]
    receipt = source(attempt/'result.json')[1]
    verify_receipt(request, receipt)
    validation = source(attempt/'independent-validation.json')[1]
    if (validation.get('state') != 'complete'
            or validation.get('conclusion') != receipt.get('independent_validation')
            or receipt['independent_validation']['native_checkpoint_sha256'] != receipt['checkpoint_sha256']):
        raise OSError('completion payload validation changed')
    return candidate


def recovery_dependencies(home, qualification):
    if qualification is None:
        return None  # H6 explicitly refuses missing platform qualification.
    from .recovered_quiescence import RecoveryDependencies
    from .launchd_closure import LaunchdClosureProvider, DarwinClosureVerifier
    return RecoveryDependencies(LaunchdClosureProvider(home, qualification),
        DarwinClosureVerifier(home), qualification)


def arm(home, attempt_id, qualification):
    """Submit a separately owned foreground finalizer before capture is armed.

    No inherited worker/repository descriptions: the finalizer must reacquire
    both only after the caller, supervisor and supported descendants release.
    A failed/ambiguous bootstrap never retries and prevents capture dispatch.
    """
    import plistlib
    import subprocess
    from .finalization_tail import Tail
    from . import backup_worker as worker
    attempt = home/'attempts'/attempt_id
    gate = worker._control_lock(attempt/'finalizer.lock')
    startup = None
    try:
        startup = Tail(home, attempt_id)
        with startup.activate():
            startup.measure([home])
            startup.check_policy()
            request = source(home/'request.json')[1]
            attempt = home/'attempts'/attempt_id
            label = 'org.lattice.finalize.'+request['job_id']+'.'+attempt_id
            definition = dict(Label=label, ProgramArguments=[sys.executable,'-B','-m',
                'lattice.backup_finalization',str(home),attempt_id],
                EnvironmentVariables=request['environment'], WorkingDirectory=str(home),
                RunAtLoad=True, KeepAlive=False, AbandonProcessGroup=False, ExitTimeOut=5,
                StandardOutPath='/dev/null', StandardErrorPath='/dev/null')
            raw = plistlib.dumps(definition,fmt=plistlib.FMT_XML,sort_keys=True)
            path = attempt/'finalizer.plist'
            # Descriptor-transfer authority remains entirely with the supervisor. This
            # process receives only immutable file identities and no execution gate.
            publish_bytes(path,raw)
            publish_bytes(attempt/'finalizer-intent.json',canonical(dict(contract_version=CONTRACT,
                request=source(home/'request.json')[0], attempt_id=attempt_id,
                definition_sha256=digest(raw), qualification=qualification,
                label=label, domain='gui/'+str(os.getuid()))))
            result = subprocess.run(['/bin/launchctl','bootstrap','gui/'+str(os.getuid()),str(path)],
                stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,
                timeout=10,check=False,close_fds=True)
            publish_bytes(attempt/'finalizer-bootstrap.json',canonical(dict(returncode=result.returncode)))
            if result.returncode != 0:
                raise OSError('independent finalizer bootstrap refused; no capture dispatch/retry')
    finally:
        if startup is not None:
            startup.close()
        os.close(gate)


def close_predecessor(home, attempt_id, qualification):
    """Actual independent-owner H6 entry; no Popen, capture or native replay.

    The returned record distinguishes closed accounting from normal eligibility.
    It does not publish worker success or retire finalizer controls.
    """
    from .recovered_quiescence import worker_ownership, recover_before_dispatch
    from .repository_operation import operation
    from . import backup_worker as worker
    request = source(home/'request.json')[1]
    with worker_ownership(home.parent/'worker.lock') as ownership:
        with operation(request['backend']['repository']) as lease:
            status = source(home/'status.json')[1]
            if status.get('attempt_id') != attempt_id:
                raise OSError('independent finalizer predecessor changed')
            result = recover_before_dispatch(home,request,ownership,lease,
                dependencies=recovery_dependencies(home,qualification))
            candidate = normal_candidate(home,attempt_id)
            if result is not None:
                # Publication action is invocation telemetry. Store only the
                # immutable acknowledgment facts so crash replay is byte exact.
                result = {key:value for key,value in result.items() if key != 'publication'}
            return dict(contract_version=CONTRACT,attempt_id=attempt_id,
                state='predecessor-accounting-closed' if result is not None else 'no-native-retirement',
                recovery=result, normal_candidate=candidate,
                execution_outcome='unknown' if candidate is None else 'verified-child-exit',
                success_published=False)


def _finish_owned(home, attempt_id, qualification, ownership, lease, tail):
    from .recovered_quiescence import recover_before_dispatch
    from . import backup_worker as worker
    from .backup_repository import record_success, successful_receipt
    from .snapshot_index import SnapshotCancelled
    request = source(home/'request.json')[1]
    attempt = home/'attempts'/attempt_id
    ledger_home = Path(request['backend']['control'])/('allocation-capture-'+request['job_id'])
    ownership.validate(home.parent/'worker.lock')
    lease.validate(request['backend']['repository'])
    if not lease.takeover:
        raise OSError('finalizer requires fresh repository exclusion')
    status = source(home/'status.json')[1]
    if status.get('attempt_id') != attempt_id:
        raise OSError('finalizer predecessor changed')
    if tail.accepted:
        from .finalization_tail import completed
        if completed(home,attempt_id) is None:
            raise OSError('committed finalizer authority unavailable')
        result = tail.body['result']
        if result.get('success_published') and successful_receipt(request,home) is None:
            raise OSError('committed finalization lost its success receipt')
        return result
    with tail.activate():
        recovered = recover_before_dispatch(home,request,ownership,lease,
            dependencies=recovery_dependencies(home,qualification))
        tail.body['phase'] = 'predecessor-closed'
        tail.save()
        candidate = normal_candidate(home,attempt_id)
        closed = dict(contract_version=CONTRACT,attempt_id=attempt_id,
            recovery={k:v for k,v in recovered.items() if k!='publication'} if recovered else None,
            execution_outcome='unknown')
        publish_bytes(attempt/'predecessor-closure.json',canonical(closed))
        if candidate is None:
            terminal = dict(status, state='cancelled' if (attempt/'cancel.json').exists() else 'interrupted',
                phase='accounting-closed-outcome-unknown', failure='No eligible verified normal outcome')
            worker._atomic(home/'status.json',terminal)
            accepted = tail.accept(ledger_home)
            tail.body.update(phase='complete',result=dict(closed,success_published=False,
                resources=accepted,redispatched=False))
            def validate_unknown():
                ownership.validate(home.parent/'worker.lock')
                lease.validate(request['backend']['repository'])
                if source(home/'status.json')[1].get('attempt_id') != attempt_id:
                    raise OSError('finalizer predecessor changed before acceptance')
                if normal_candidate(home,attempt_id) is not None:
                    raise OSError('normal outcome changed before unknown-outcome acceptance')
            tail.save(validate=validate_unknown)
            return tail.body['result']
        if recovered is None:
            raise OSError('normal success requires independently committed predecessor closure')
        plan = dict(candidate=candidate,supervisor=source(attempt/'supervisor-outcome.json')[0],
            receipt=source(attempt/'result.json')[0],request=source(home/'request.json')[0],
            retirement=source(home/'recovered-quiescence-ack.json')[0])
        if tail.body['plan'] is not None and tail.body['plan'] != plan:
            raise OSError('finalizer normal publication inputs changed')
        tail.body['plan'] = plan
        tail.accept(ledger_home)  # Zero registration and budget guard BEFORE publication.
        if normal_candidate(home,attempt_id) != candidate:
            raise SnapshotCancelled('normal outcome changed or cancelled at success boundary')
        tail.body['phase'] = 'publishing'
        tail.save()
        ownership.validate(home.parent/'worker.lock')
        lease.validate(request['backend']['repository'])
        receipt = source(attempt/'result.json')[1]
        success = record_success(request,home,attempt_id)
        # Consumers require the tail commit, including when a crash leaves this
        # last-good projection visible before its final accounting acceptance.
        projection = dict(receipt,managed_finalization=dict(home=str(home),attempt_id=attempt_id))
        promoted = worker._promote(home.parent,request,projection)
        terminal = dict(state='complete',attempt_id=attempt_id,phase='independently-finalized',
            publication=receipt,failure=None,
            publication_scope='current-source' if promoted else 'historical; source changed or newer boundary already retained')
        worker._atomic(home/'status.json',terminal)
        worker._atomic(attempt/'finalizer-terminal.json',terminal)
        accepted = tail.accept(ledger_home)  # Includes ack, status, SQL close and promotion.
        if normal_candidate(home,attempt_id) != candidate:
            raise SnapshotCancelled('normal outcome changed or cancelled before final commit')
        tail.body.update(phase='complete',result=dict(closed,success_published=True,normal_outcome='verified-child-exit',
            success=digest((home/'native-success.json').read_bytes()),
            receipt=plan['receipt']['sha256'],resources=accepted,redispatched=False))
        def validate_success():
            ownership.validate(home.parent/'worker.lock')
            lease.validate(request['backend']['repository'])
            if source(home/'status.json')[1].get('attempt_id') != attempt_id:
                raise OSError('finalizer predecessor changed before acceptance')
            if (normal_candidate(home,attempt_id) != candidate
                    or source(home/'request.json')[0] != plan['request']
                    or source(attempt/'supervisor-outcome.json')[0] != plan['supervisor']
                    or source(attempt/'result.json')[0] != plan['receipt']
                    or source(home/'recovered-quiescence-ack.json')[0] != plan['retirement']
                    or digest((home/'native-success.json').read_bytes()) != tail.body['result']['success']):
                raise SnapshotCancelled('normal outcome changed or cancelled before acceptance publication')
        tail.save(validate=validate_success)  # Separate provisional sync and acceptance publication.
        return tail.body['result']


@retained_entry
def resume_finalizer(home, attempt_id):
    """Explicit resume dispatches an independent owner, never capture/native work."""
    import plistlib
    import subprocess
    import uuid
    from . import backup_worker as worker
    from .recovered_quiescence import worker_ownership
    from .repository_operation import operation
    from .finalization_tail import Tail, completed
    request = source(home/'request.json')[1]
    attempt = home/'attempts'/attempt_id
    intent = source(attempt/'finalizer-intent.json')[1]
    worker._check_runtime_binding(request)
    # These are fresh descriptions; an escaped supported holder keeps resume
    # unavailable. The new launchd owner inherits none of these descriptions.
    with worker_ownership(home.parent/'worker.lock'), operation(request['backend']['repository']):
        fd = worker._control_lock(attempt/'finalizer.lock')
        try:
            done = completed(home,attempt_id,_gate_fd=fd)
            if done is not None:
                from .backup_repository import successful_receipt
                # Release the finalizer gate before ordinary receipt readers
                # acquire it; worker/repository exclusion remains held.
                os.close(fd)
                fd = None
                if done['result'].get('success_published') and successful_receipt(request,home) is None:
                    raise OSError('completed finalizer success receipt unavailable')
                return done['result']
            token = uuid.uuid4().hex
            definition = plistlib.loads((attempt/'finalizer.plist').read_bytes())
            definition['Label'] += '.resume.'+token
            path = attempt/('finalizer-resume-'+token+'.plist')
            tail = Tail(home,attempt_id)
            try:
                with tail.activate():
                    publish_bytes(path,plistlib.dumps(definition,fmt=plistlib.FMT_XML,sort_keys=True))
                    publish_bytes(attempt/('finalizer-resume-'+token+'.json'),canonical(dict(
                        request=source(home/'request.json')[0],attempt_id=attempt_id,
                        predecessor_intent=source(attempt/'finalizer-intent.json')[0],
                        definition_sha256=digest(path.read_bytes()),token=token,state='dispatch-intent')))
                    result = subprocess.run(['/bin/launchctl','bootstrap',intent['domain'],str(path)],
                        stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,
                        timeout=10,check=False,close_fds=True)
                    publish_bytes(attempt/('finalizer-resume-'+token+'-bootstrap.json'),canonical(dict(returncode=result.returncode)))
                    if result.returncode != 0:
                        raise OSError('finalizer continuation bootstrap refused; inspect retained intent')
                return dict(state='independent-finalizer-dispatched',attempt_id=attempt_id,token=token,redispatched=False)
            finally:
                tail.close()
        finally:
            if fd is not None:
                os.close(fd)


def _startup_gate(path, deadline):
    """Bootstrap reporting and owner exclusion share one finite startup wait."""
    from . import backup_worker as worker
    while True:
        try:
            return worker._control_lock(path)
        except (worker.BackupJobActive,BlockingIOError) as error:
            if time.monotonic()>=deadline:
                raise TimeoutError('independent finalizer startup deadline exceeded') from error
            time.sleep(min(0.1,max(0,deadline-time.monotonic())))


@retained_entry
def main(home, attempt_id):
    from . import backup_worker as worker
    from .recovered_quiescence import worker_ownership
    from .repository_operation import operation
    from .finalization_tail import Tail
    attempt = home/'attempts'/attempt_id
    intent = source(attempt/'finalizer-intent.json')[1]
    if (intent.get('contract_version') != CONTRACT or intent['attempt_id'] != attempt_id
            or intent['request'] != source(home/'request.json')[0]
            or intent['definition_sha256'] != digest((attempt/'finalizer.plist').read_bytes())):
        raise OSError('finalizer immutable binding differs')
    request = source(home/'request.json')[1]
    worker._check_runtime_binding(request)
    deadline = time.monotonic()+request['limits']['wall_seconds']+30
    fd = _startup_gate(attempt/'finalizer.lock',deadline)
    tail = None
    try:
        tail = Tail(home,attempt_id)
        while True:
            try:
                with worker_ownership(home.parent/'worker.lock') as ownership:
                    with operation(request['backend']['repository']) as lease:
                        gate = worker._control_lock(home/'completion.lock')
                        try:
                            with tail.activate():
                                result = _finish_owned(home,attempt_id,intent['qualification'],ownership,lease,tail)
                            tail.close()  # The completed finalizer is never reopened for cleanup writes.
                            os.close(fd)
                            fd = None
                            if result.get('success_published'):
                                from .backup_repository import retire_success
                                try:
                                    disposal = retire_success(request,home,lease,worker_fd=ownership.fd)
                                except Exception as error:
                                    disposal = dict(state='pending',error=dict(type=type(error).__name__,message=str(error)),continuation='resume')
                                return dict(result,payload_retirement=disposal)
                            return result
                        finally:
                            os.close(gate)
            except (worker.BackupJobActive,BlockingIOError):
                if time.monotonic()>=deadline:
                    raise TimeoutError('independent finalizer exclusion deadline exceeded')
                time.sleep(0.1)
    except BaseException as error:
        if tail is not None and not tail.accepted and not tail.committed:
            # The prepaid journal remains writable even when no additional
            # diagnostic allocation can be admitted. Never lose the cause just
            # because reporting the refusal would itself exceed the budget.
            failure = dict(contract_version=CONTRACT,attempt_id=attempt_id,
                state='finalizer-failed',error_type=type(error).__name__,
                message=str(error)[:8192],control_accounting='retained-in-tail; acceptance-pending')
            tail.body['failure'] = failure
            tail.save()
            from .snapshot_index import SnapshotResourceRefusal
            try:
                with tail.activate():
                    path=attempt/'finalizer-failure.json'
                    if not path.exists():
                        publish_bytes(path,canonical(failure))
            except SnapshotResourceRefusal:
                pass  # Exact diagnostic is already durable in the prepaid arena.
        raise
    finally:
        if tail is not None:
            tail.close()
        if fd is not None:
            os.close(fd)


@retained_entry
def entry(home, attempt_id):
    return main(home,attempt_id)


if __name__ == '__main__':
    entry(Path(sys.argv[1]),sys.argv[2])
