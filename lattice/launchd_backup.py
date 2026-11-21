"""Explicit launchd foreground route; absent from default service assembly.

SCM_RIGHTS transfers the caller's *open descriptions*, not recorded fd numbers.
Immutable native application records bind each protocol boundary. A consumed
gate is never repaired into permission to run again. Recovery is H6's separate
fresh-exclusion path, never launchctl kickstart, status, or group-absence proof.
"""
from .production_writer_boundary import retained_entry
from contextlib import closing
from dataclasses import dataclass
import array
import fcntl
import hashlib
import math
import os
from pathlib import Path
import plistlib
import socket
import stat
import struct
import subprocess
import sys
import tempfile
import time
import uuid

from .canonical import canonical_bytes, strict_json_loads
from .durability import sync_file, sync_directory
from .file_birth import lstat as allocation_lstat

ROUTE = 'launchd-foreground-v1'
CONTRACT = 'LatticeLaunchdDispatch/1.0'
MAX_MESSAGE = 16384
MAX_FDS = 32


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def read(path):
    from .backup_worker import _read
    return _read(path)


def seal(path, value):
    """Single-use durable record; a partial/crashed write refuses continuation.

    O_EXCL is the launch gate. Never replace a malformed or partial gate, since
    dispatch may already have happened before its newest acknowledgment.
    """
    raw = canonical_bytes(value)
    with path.open('xb') as output:
        os.chmod(path, 0o600)
        output.write(raw)
        output.flush()
        sync_file(output.fileno())
    sync_directory(path.parent)
    return digest(raw)


def physical(fd):
    info = os.fstat(fd)
    return [info.st_dev, info.st_ino, stat.S_IFMT(info.st_mode)]


def endpoint_allocations(address):
    """Retain the short-lived endpoint's measured allocation, never a credit.

    After bind, this private directory has exactly one socket. The handoff only
    reads it until the caller unlinks that exact socket and directory. Its two
    inode maxima travel with the durable intent/ack even if cleanup precedes
    ledger startup. These are filesystem bytes, not socket-buffer memory.
    """
    from .backup_allocation import allocation, birth
    if sorted(path.name for path in address.parent.iterdir()) != [address.name]:
        raise OSError('unexpected ownership endpoint member')
    rows = []
    for path, mode in ((address.parent, stat.S_IFDIR), (address, stat.S_IFSOCK)):
        info = allocation_lstat(path)
        if stat.S_IFMT(info.st_mode) != mode:
            raise OSError('ownership endpoint type differs')
        rows.append(dict(path=str(path), physical=[info.st_dev, info.st_ino, mode],
                         birth=birth(info), bytes=allocation(info)))
    return rows


def validate_endpoint_allocations(intent, observed):
    expected = intent['handoff_allocations']
    address = Path(intent['socket'])
    if (not isinstance(observed, list) or len(observed) != 2
            or not isinstance(expected, list) or len(expected) != 2):
        raise OSError('ownership endpoint allocation count differs')
    for old, row, path, mode in zip(expected, observed,
            (address.parent, address), (stat.S_IFDIR, stat.S_IFSOCK)):
        if (old.get('path') != str(path) or row.get('path') != str(path)
                or not isinstance(old.get('physical'), list) or len(old['physical']) != 3
                or old['physical'][2] != mode or row.get('physical') != old['physical']
                or not isinstance(old.get('birth'), str) or row.get('birth') != old['birth']
                or type(old.get('bytes')) is not int or old['bytes'] < 0
                or type(row.get('bytes')) is not int or row['bytes'] < old['bytes']):
            raise OSError('ownership endpoint allocation identity/maximum differs')


def cover_controls(ledger, attempt):
    """Keep job controls live independently of retireable native command scopes."""
    intent = read(attempt/'dispatch-intent.json')
    from .backup_worker import _digest
    ack = read(attempt/'ownership-ack.json')
    validate_ack(ack, intent, _digest(attempt/'dispatch-intent.json'))
    # Re-admission by capture/recovery cannot double-charge or erase this floor.
    rows = ack['handoff_allocations']
    with ledger.observation(), ledger.serialized():
        ledger._charge_anonymous({(row['physical'][0], row['physical'][1], row['birth']): row['bytes']
                                 for row in rows}, 'control')
        ledger.db.commit()
    ledger.watch(attempt.parent.parent, tree=True)
    for name in ('supervisor.log', 'child.log', 'launchd.stdout', 'launchd.stderr',
                 'bootstrap.stdout', 'bootstrap.stderr'):
        ledger.watch(attempt/name)


def remaining(sock, deadline):
    left = deadline - time.monotonic()
    if left <= 0:
        raise TimeoutError('ownership handoff deadline exceeded')
    sock.settimeout(left)


def send(sock, value, fds=(), *, deadline):
    raw = canonical_bytes(value)
    if len(raw) > MAX_MESSAGE or len(fds) > MAX_FDS:
        raise OSError('ownership message bound exceeded')
    frame = struct.pack('!I', len(raw)) + raw
    ancillary = [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array('i', fds))] if fds else []
    remaining(sock, deadline)
    sent = sock.sendmsg([frame], ancillary)
    if sent <= 0:
        raise OSError('ownership frame not sent')
    # SCM_RIGHTS accompanies only the first byte: never resend it on a short send.
    while sent < len(frame):
        remaining(sock, deadline)
        count = sock.send(frame[sent:])
        if count <= 0:
            raise OSError('ownership frame incomplete')
        sent += count


def receive(sock, *, count=0, deadline):
    """Framed stream, strict ancillary grammar, and cleanup on *every* refusal.

    recvmsg is used for every fragment so ancillary data on a later fragment
    cannot disappear into an ordinary recv. Header/body reads never over-read a
    frame; unknown/truncated ancillary and partial descriptor integers refuse.
    """
    fds, chunks = [], []
    rights_messages = 0
    bad_ancillary = False
    try:
        def exact(size):
            nonlocal bad_ancillary, rights_messages
            result = bytearray()
            while len(result) < size:
                remaining(sock, deadline)
                data, ancillary, flags, _ = sock.recvmsg(size-len(result), socket.CMSG_SPACE(MAX_FDS * array.array('i').itemsize))
                for level, kind, raw in ancillary:
                    if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                        rights_messages += 1
                        values = array.array('i')
                        whole = len(raw) - len(raw) % values.itemsize
                        values.frombytes(raw[:whole])
                        fds.extend(values)
                        if whole != len(raw) or rights_messages != 1 or len(chunks) or result:
                            bad_ancillary = True
                    else:
                        bad_ancillary = True
                if flags & (socket.MSG_CTRUNC | socket.MSG_TRUNC) or bad_ancillary or len(fds) > MAX_FDS:
                    raise OSError('invalid/truncated ownership ancillary')
                if not data:
                    raise OSError('caller/receiver lost before ownership commit')
                result.extend(data)
            chunks.append(bytes(result))
            return bytes(result)
        length = struct.unpack('!I', exact(4))[0]
        if length <= 0 or length > MAX_MESSAGE:
            raise OSError('ownership frame length invalid')
        raw = exact(length)
        value = strict_json_loads(raw)
        if canonical_bytes(value) != raw or len(fds) != count:
            raise OSError('ownership message encoding/descriptor count differs')
        for fd in fds:
            os.set_inheritable(fd, False)
        return value, tuple(fds)
    except BaseException:
        for fd in fds:
            os.close(fd)
        raise


def roles(worker_fd, inherited_fds, operation_fd):
    items = [('worker', worker_fd)]
    if operation_fd is not None:
        items.append(('repository', operation_fd))
    items.extend(('reservation:'+str(i), fd) for i, fd in enumerate(dict.fromkeys(inherited_fds))
                 if fd not in (worker_fd, operation_fd))
    if len(items) > MAX_FDS:
        raise OSError('ownership descriptor bound exceeded')
    return items


def validate_fds(intent, fds, home, request):
    expected = intent['roles']
    if len(fds) != len(expected) or not expected or expected[0]['role'] != 'worker':
        raise OSError('ownership role count/order differs')
    names = [item['role'] for item in expected]
    if len(set(names)) != len(names):
        raise OSError('duplicate ownership role')
    result = {}
    for item, fd in zip(expected, fds):
        if physical(fd) != item['physical']:
            raise OSError('ownership physical description differs')
        result[item['role']] = fd
    for name, path, mode in [('worker', home.parent/'worker.lock', stat.S_IFREG),
                             ('repository', Path(request['backend']['repository']), stat.S_IFDIR)]:
        fd = result.get(name)
        info = path.stat()
        if fd is None or physical(fd) != [info.st_dev, info.st_ino, mode]:
            raise OSError('ownership does not name bound '+name)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return result


def bound(home, attempt_id, *, require_source=True):
    from .backup_worker import _check_binding, _digest
    attempt = home/'attempts'/attempt_id
    intent = read(attempt/'dispatch-intent.json')
    request = read(home/'request.json')
    launch = read(attempt/'launch.json')
    if (intent['contract_version'] != CONTRACT or intent['route'] != ROUTE
            or intent['attempt_id'] != attempt_id or intent['job_id'] != request['job_id']
            or intent['home'] != str(home) or launch['attempt_id'] != attempt_id
            or launch.get('lifetime_route') != ROUTE
            or launch.get('request_sha256') != intent['request_sha256']
            or intent['request_sha256'] != _digest(home/'request.json')
            or intent['launch_sha256'] != _digest(attempt/'launch.json')
            or intent['definition_sha256'] != _digest(attempt/'job.plist')
            or intent['python_sha256'] != _digest(Path(sys.executable).resolve())
            or request['python']['executable'] != sys.executable
            or request['python']['version'] != sys.version):
        raise OSError('launchd immutable request/runtime/definition binding differs')
    if require_source:
        _check_binding(request)
    else:
        _check_binding(request, require_source=False)
    return intent, request


def validate_ack(ack, intent, intent_sha):
    if (ack.get('contract_version') != CONTRACT or ack.get('attempt_id') != intent['attempt_id']
            or ack.get('intent_sha256') != intent_sha or ack.get('roles') != intent['roles']
            or type(ack.get('pid')) is not int or ack['pid'] <= 1
            or ack.get('pgid') != ack['pid']):
        raise OSError('ownership acknowledgment binding differs')
    validate_endpoint_allocations(intent, ack.get('handoff_allocations'))


@dataclass(frozen=True)
class LaunchdAdapter:
    """Explicit source/test injection, never a default activation switch.

    This route is intentionally callable before production activation for an
    isolated parent-owned qualification. It does not mint H6 qualification.
    """
    handoff_seconds: float = 10.0
    closure_qualification: dict | None = None

    def __post_init__(self):
        if type(self.handoff_seconds) not in (int, float) or not math.isfinite(self.handoff_seconds) or not 0 < self.handoff_seconds <= 30:
            raise ValueError('handoff budget must be finite and at most 30 seconds')

    def launch(self, home, attempt_id, worker_fd, inherited_fds, operation_fd):
        from .backup_worker import _digest
        attempt = home/'attempts'/attempt_id
        request = read(home/'request.json')
        if request['backend']['kind'] != 'restic-online-v1':
            raise OSError('launchd qualification route requires repository ownership')
        if sys.platform != 'darwin':
            raise OSError('launchd route requires macOS')
        token = uuid.uuid4().hex
        label = 'org.lattice.backup.'+request['job_id']+'.'+attempt_id
        items = roles(worker_fd, inherited_fds, operation_fd)
        # Darwin sockaddr_un is short; the normal attempt path cannot fit.
        # This exact private endpoint remains a named control-writer obligation.
        endpoint = Path(tempfile.mkdtemp(prefix='lb-', dir='/private/tmp'))
        address = endpoint/'handoff'
        deadline = time.monotonic()+self.handoff_seconds
        try:
            with closing(socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)) as server:
                server.bind(str(address)); server.listen(1)
                definition = dict(Label=label, ProgramArguments=[sys.executable, '-B', '-m', 'lattice.launchd_backup', str(home), attempt_id],
                    EnvironmentVariables=request['environment'], WorkingDirectory=str(home), RunAtLoad=True,
                    KeepAlive=False, AbandonProcessGroup=False, ExitTimeOut=5,
                    StandardOutPath=str(attempt/'launchd.stdout'), StandardErrorPath=str(attempt/'launchd.stderr'))
                raw = plistlib.dumps(definition, fmt=plistlib.FMT_XML, sort_keys=True)
                with (attempt/'job.plist').open('xb') as output:
                    output.write(raw); output.flush(); sync_file(output.fileno())
                sync_directory(attempt)
                intent = dict(contract_version=CONTRACT, route=ROUTE, attempt_id=attempt_id, job_id=request['job_id'],
                    home=str(home), label=label, domain='gui/'+str(os.getuid()), token=token,
                    socket=str(address),
                    handoff_allocations=endpoint_allocations(address),
                    request_sha256=_digest(home/'request.json'), launch_sha256=_digest(attempt/'launch.json'),
                    definition_sha256=digest(raw), python_sha256=_digest(Path(sys.executable).resolve()),
                    deadline_monotonic=deadline, roles=[dict(role=name, physical=physical(fd)) for name,fd in items])
                intent_sha = seal(attempt/'dispatch-intent.json', intent)
                validate_fds(intent, tuple(fd for _,fd in items), home, request)
                from .backup_finalization import arm
                arm(home, attempt_id, self.closure_qualification)
                # No submit/kickstart: no failure restart, and no retry after an
                # ambiguous bootstrap. Persist diagnostic output in owned home.
                with (attempt/'bootstrap.stdout').open('xb') as out, (attempt/'bootstrap.stderr').open('xb') as err:
                    result = subprocess.run(['/bin/launchctl', 'bootstrap', intent['domain'], str(attempt/'job.plist')],
                        stdin=subprocess.DEVNULL, stdout=out, stderr=err,
                        timeout=max(0.001, deadline-time.monotonic()), check=False)
                seal(attempt/'bootstrap-result.json', dict(returncode=result.returncode, intent_sha256=intent_sha))
                if result.returncode != 0:
                    raise OSError('launchd bootstrap refused; inspect retained output; no retry')
                remaining(server, deadline)
                conn, _ = server.accept()
                with closing(conn):
                    hello, _ = receive(conn, deadline=deadline)
                    if hello != dict(phase='hello', token=token, attempt_id=attempt_id):
                        raise OSError('launchd receiver challenge differs')
                    send(conn, dict(phase='ownership', token=token, intent_sha256=intent_sha),
                         tuple(fd for _,fd in items), deadline=deadline)
                    receipt, _ = receive(conn, deadline=deadline)
                    ack = read(attempt/'ownership-ack.json')
                    validate_ack(ack, intent, intent_sha)
                    ack_sha = _digest(attempt/'ownership-ack.json')
                    if receipt != dict(phase='acknowledged', ack_sha256=ack_sha):
                        raise OSError('durable ownership acknowledgment differs')
                    commit = dict(intent_sha256=intent_sha, ack_sha256=ack_sha)
                    seal(attempt/'caller-commit.json', commit)
                    send(conn, dict(phase='commit', **commit), deadline=deadline)
        finally:
            # Only our exact endpoint, never an attempt/result/control tree.
            if address.exists():
                address.unlink()
            endpoint.rmdir()


@retained_entry
def bootstrap(home, attempt_id):
    """Run as launchd's foreground job leader, then supervise in this process."""
    from . import backup_worker as worker
    attempt = home/'attempts'/attempt_id
    intent, request = bound(home, attempt_id)
    if os.getpid() != os.getpgrp():
        raise OSError('launchd supervisor must be foreground process-group leader')
    if (attempt/'launch-consumed.json').exists():
        raise OSError('launch gate already consumed; never redispatch')
    intent_sha = worker._digest(attempt/'dispatch-intent.json')
    fds = ()
    try:
        with closing(socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)) as conn:
            deadline = intent['deadline_monotonic']
            remaining(conn, deadline); conn.connect(intent['socket'])
            send(conn, dict(phase='hello', token=intent['token'], attempt_id=attempt_id), deadline=deadline)
            message, fds = receive(conn, count=len(intent['roles']), deadline=deadline)
            if message != dict(phase='ownership', token=intent['token'], intent_sha256=intent_sha):
                raise OSError('ownership transfer attempt differs')
            mapped = validate_fds(intent, fds, home, request)
            ack = dict(contract_version=CONTRACT, attempt_id=attempt_id, intent_sha256=intent_sha,
                roles=intent['roles'], pid=os.getpid(), pgid=os.getpgrp(), parent_pid=os.getppid(),
                handoff_allocations=endpoint_allocations(Path(intent['socket'])))
            validate_ack(ack, intent, intent_sha)
            ack_sha = seal(attempt/'ownership-ack.json', ack)
            send(conn, dict(phase='acknowledged', ack_sha256=ack_sha), deadline=deadline)
            commit, _ = receive(conn, deadline=deadline)
            expected = dict(intent_sha256=intent_sha, ack_sha256=ack_sha)
            if commit != dict(phase='commit', **expected) or read(attempt/'caller-commit.json') != expected:
                raise OSError('caller did not durably commit ownership transfer')
            bound(home, attempt_id)
            seal(attempt/'launch-consumed.json', expected)
        # Same foreground process. Never call the old detached launcher here.
        worker._supervise(home, attempt_id, mapped['worker'],
            tuple(fd for name,fd in mapped.items() if name != 'worker'),
            managed_operation_fd=mapped['repository'])
    finally:
        for fd in fds:
            os.close(fd)


def refuse_redispatch(home):
    """Called only AFTER committed H6 acknowledgment recovery was considered."""
    try:
        status = read(home/'status.json')
    except FileNotFoundError:
        return
    if not status.get('attempt_id'):
        return
    attempt = home/'attempts'/status['attempt_id']
    if (attempt/'dispatch-intent.json').exists():
        raise OSError('retained launchd attempt requires closure/reconciliation; no capture redispatch')


def guardian(ledger, attempt, inherited_fds):
    """Bind the concrete native bridge to this managed capture child."""
    home = attempt.parent.parent
    intent, request = bound(home, attempt.name)
    from .backup_worker import _digest
    ack = read(attempt/'ownership-ack.json')
    validate_ack(ack, intent, _digest(attempt/'dispatch-intent.json'))
    expected = dict(intent_sha256=_digest(attempt/'dispatch-intent.json'), ack_sha256=_digest(attempt/'ownership-ack.json'))
    if (read(attempt/'launch-consumed.json') != expected or read(attempt/'caller-commit.json') != expected
            or os.getppid() != ack['pid'] or os.getpgrp() != ack['pgid']):
        raise OSError('managed capture left exact supervisor group')
    # Capture inherits the same numeric values through direct Popen, but the
    # physical descriptions, not these numbers, establish authority.
    required = {tuple(item['physical']) for item in intent['roles']}
    if not required.issubset({tuple(physical(fd)) for fd in inherited_fds}):
        raise OSError('managed capture lost ownership descriptions')
    authority = dict(contract_version='LatticeLaunchdGuardian/1.0', settlement_id=attempt.name,
        execution=ledger.execution, baseline=ledger.baseline, pgid=ack['pgid'], importer_pid=os.getpid(),
        parent_pid=ack['parent_pid'], supervision=str(attempt/'ownership-ack.json'), **expected)
    seal(attempt/'native-guardian.json', authority)
    return authority


def validate_retained_guardian(authority, home, attempt_id, baseline):
    """Historical binding only: never certify closure or refresh past telemetry."""
    from .backup_worker import _digest
    attempt = home/'attempts'/attempt_id
    intent = read(attempt/'dispatch-intent.json')
    ack = read(attempt/'ownership-ack.json')
    intent_sha = _digest(attempt/'dispatch-intent.json')
    validate_ack(ack, intent, intent_sha)
    request = read(home/'request.json')
    expected = dict(intent_sha256=intent_sha, ack_sha256=_digest(attempt/'ownership-ack.json'))
    if (intent['contract_version'] != CONTRACT or intent['route'] != ROUTE
            or intent['attempt_id'] != attempt_id or intent['job_id'] != request['job_id']
            or intent['home'] != str(home)
            or intent['request_sha256'] != _digest(home/'request.json')
            or intent['launch_sha256'] != _digest(attempt/'launch.json')
            or intent['definition_sha256'] != _digest(attempt/'job.plist')
            or read(attempt/'launch-consumed.json') != expected
            or read(attempt/'caller-commit.json') != expected
            or authority.get('contract_version') != 'LatticeLaunchdGuardian/1.0'
            or authority.get('settlement_id') != attempt_id
            or authority.get('execution') != 'capture-'+request['job_id']
            or authority.get('baseline') != baseline
            or authority.get('pgid') != ack['pgid']
            or authority.get('parent_pid') != ack['parent_pid']
            or authority.get('supervision') != str(attempt/'ownership-ack.json')
            or any(authority.get(key) != value for key,value in expected.items())):
        raise OSError('retained launchd guardian binding differs')


def validate_guardian(authority, ledger):
    attempt = Path(authority['supervision']).parent
    validate_retained_guardian(authority, attempt.parent.parent, attempt.name, ledger.baseline)
    if (authority['execution'] != ledger.execution or authority['importer_pid'] != os.getpid()
            or authority['pgid'] != os.getpgrp() or authority['pgid'] != os.getppid()
            or authority != read(attempt/'native-guardian.json')):
        raise OSError('live launchd native owner differs')


if __name__ == '__main__':
    bootstrap(Path(sys.argv[1]), sys.argv[2])
