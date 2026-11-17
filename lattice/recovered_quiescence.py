"""Accounting recovery after writer loss, without an original-parent handle.

No platform implementation is enabled here. A qualified closure provider AND
its separately qualified verifier are required for unresolved execution. The
existing worker/repository exclusion remains held through durable publication.
Neither closure nor accounting retirement reconstructs execution success or a
historical RSS peak. Application records use the ledger's FULL transaction.
"""
from contextlib import closing, contextmanager
from dataclasses import dataclass
import fcntl
import json
import math
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import sys
import time
import uuid

from .backup_allocation import AllocationLedger, allocation, ledger_serialized, native_takeover_snapshot
from .canonical import generated_object
from .native_settlement import (MAX_RECORD, bounded_read, canonical, digest,
                                exact_path, publish_bytes, source)
from .snapshot_index import SnapshotResourceRefusal
from .allocation_retirement import guarded_sample

CONTRACT = 'LatticeRecoveredQuiescence/1.0'
QUALIFICATION = 'LatticeQuiescenceQualification/1.0'
REQUIRED_PROPERTIES = {
    'supported-descendant-lifetime', 'worker-and-repository-descriptor-propagation',
    'complete-allocation-descriptor-closure', 'no-automatic-command-replay',
    'current-independent-closure-verification',
}
_WORKER_MINT = object()


@dataclass(frozen=True)
class RecoveryDependencies:
    """Required, externally qualified platform inputs; no default adapter.

    provider.observe(binding, ownership) returns a current closure document.
    verifier.verify(document, binding, ownership) independently checks the
    qualified OS evidence and returns exactly True. Identity strings and the
    qualification's digest bind both implementations to their qualified route.
    Arbitrary same-user Python injection is outside this trust boundary.
    """
    provider: object
    verifier: object
    qualification: dict


class WorkerOwnership:
    def __init__(self, path, fd, *, _mint=None):
        if _mint is not _WORKER_MINT:
            raise OSError('borrowed worker description cannot mint recovery ownership')
        self.path, self.fd = exact_path(path), fd
        info = os.fstat(fd)
        self.identity = [info.st_dev, info.st_ino]
        self.acquisition = uuid.uuid4().hex

    def validate(self, path):
        if not self.acquisition or exact_path(path) != self.path:
            raise OSError('fresh worker ownership required')
        opened, named = os.fstat(self.fd), self.path.stat()
        if (not stat.S_ISREG(opened.st_mode)
                or [opened.st_dev, opened.st_ino] != self.identity
                or [named.st_dev, named.st_ino] != self.identity):
            raise OSError('worker ownership physical identity differs')
        fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)


@contextmanager
def worker_ownership(path):
    """Open/acquire our own description; accepting a borrowed fd is forbidden."""
    from .backup_worker import _control_lock
    fd = _control_lock(path)
    owner = WorkerOwnership(path, fd, _mint=_WORKER_MINT)
    try:
        yield owner
    finally:
        owner.acquisition = None
        os.close(fd)  # Never LOCK_UN a description a supported child may retain.


def _read_state(home, key, limit=MAX_RECORD):
    """Bounded named read only; never create a missing ledger during recovery."""
    path = exact_path(home / 'ledger.sqlite3')
    began = time.monotonic()
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro', uri=True, timeout=0.1)) as db:
        db.set_progress_handler(lambda: int(time.monotonic()-began >= 6.0), 1000)
        row = db.execute('SELECT substr(v,1,?),length(CAST(v AS BLOB)) FROM state WHERE k=?',
                         (limit+1, key)).fetchone()
    if time.monotonic()-began >= 6.0 or (row is not None and row[1] > limit):
        raise OSError('bounded recovery record unavailable/stale')
    return None if row is None else row[0].encode('utf-8')


def _identity(path):
    info = exact_path(path).stat()
    return [info.st_dev, info.st_ino]


def _pending(home):
    with closing(sqlite3.connect((home/'ledger.sqlite3').as_uri()+'?mode=ro', uri=True, timeout=0.1)) as db:
        live = db.execute("SELECT 1 FROM state WHERE k>='native:' AND k<'native;' LIMIT 1").fetchone()
        committed = db.execute("SELECT 1 FROM state WHERE k>='recovered-quiescence:' AND k<'recovered-quiescence;' LIMIT 1").fetchone()
    if committed is not None:
        raise OSError('committed recovery intent missing; capture not dispatched')
    return live is not None


def _attempt(value):
    if (not isinstance(value, str) or len(value) != 32
            or any(c not in '0123456789abcdef' for c in value)):
        raise OSError('exact predecessor attempt identity required')
    return value


def _decode(raw):
    value = json.loads(raw)
    # Reject NaN, duplicate keys and alternate encodings for our own records.
    if canonical(value) != raw:
        raise OSError('noncanonical recovery record')
    return value


def _validate_intent(intent, home, request, lease):
    binding = intent['binding']
    backend = request['backend']
    request_ref, actual_request = source(home/'request.json')
    predecessor = _attempt(binding['predecessor']['attempt_id'])
    launch_ref, launch = source(home/'attempts'/predecessor/'launch.json')
    ledger_home = exact_path(Path(backend['control'])/('allocation-capture-'+request['job_id']))
    if (intent['contract_version'] != CONTRACT or binding['job_id'] != request['job_id']
            or binding['execution'] != 'capture-'+request['job_id']
            or binding['request'] != request_ref or actual_request != request
            or binding['predecessor']['launch'] != launch_ref
            or launch.get('attempt_id') != predecessor
            or launch.get('request_sha256') != request_ref['sha256']
            or binding['repository'] != backend['repository']
            or binding['repository_id'] != backend['repository_id']
            or binding['repository_identity'] != list(lease.identity)
            or binding['ledger_home'] != str(ledger_home)
            or binding['ledger_identity'] != _identity(ledger_home/'ledger.sqlite3')
            or binding['config_sha256'] != digest(_read_state(ledger_home, 'config'))
            or binding['baseline'] != _read_state(ledger_home, 'baseline').decode()
            or _read_state(ledger_home, 'phase') != b'sealed'):
        raise OSError('recovery predecessor/request/repository/ledger identity differs')
    status = intent['original_status']
    if (digest(status['utf8'].encode()) != status['source']['sha256']
            or status['source']['ref'] != str(home/'status.json')
            or json.loads(status['utf8'])['attempt_id'] != predecessor):
        raise OSError('recovery original attempt status differs')
    allowed = {predecessor}
    guardian = launch.get('native_guardian')
    if launch.get('lifetime_route') == 'launchd-foreground-v1':
        managed = home/'attempts'/predecessor/'native-guardian.json'
        if managed.exists():
            guardian = json.loads(bounded_read(managed))
            from .launchd_backup import validate_retained_guardian
            validate_retained_guardian(guardian, home, predecessor, binding['baseline'])
    if guardian is not None:
        if guardian['execution'] != binding['execution'] or guardian['baseline'] != binding['baseline']:
            raise OSError('launch guardian predecessor identity differs')
        allowed.add(guardian['settlement_id'])
    for key, raw in binding['registrations']:
        item = json.loads(raw)
        if (not key.startswith('native:') or item.get('attempt_id') not in allowed
                or item.get('execution') != binding['execution']
                or item.get('baseline') != binding['baseline']
                or (item.get('guardian') is not None and item['guardian'] != guardian)):
            raise OSError('registration does not belong to exact predecessor launch')
    return ledger_home


def _scopes(binding):
    return sorted({name for _, raw in binding['registrations']
                   for name in json.loads(raw).get('scopes', [json.loads(raw)['home']])})


def _history(body):
    """Extend the prior completed chain with recovered facts, never fake reap."""
    previous = body['binding']['lineage']
    rows = []
    for _, raw in body['binding']['registrations']:
        item = json.loads(raw)
        if item.get('active_history_version') != 1:
            continue
        if item['attempt_id'] != previous['attempt']:
            raise OSError('recovery requires exact completed command attempt lineage')
        encoded = canonical(dict(contract_version=CONTRACT, command=item, previous=previous,
            recovery_body_sha256=digest(canonical(body)), execution_outcome='unknown')).decode()
        rows.append((item['registration_id'], item['attempt_id'], encoded))
        previous = dict(attempt=item['attempt_id'], count=previous['count']+1, head=digest(encoded.encode()))
    return rows, previous


def _qualification(dependencies):
    if not isinstance(dependencies, RecoveryDependencies):
        raise OSError('qualified production closure provider and independent verifier required; capture not dispatched')
    ref, value = source(dependencies.qualification['ref'])
    if value.get('contract_version') == 'IsolatedClosureExperiment/1':
        from .isolated_experimental_admission import validate_experiment
        return validate_experiment(dependencies, ref, value)
    if (ref != dependencies.qualification or value['contract_version'] != QUALIFICATION
            or value['state'] != 'qualified' or value['platform'] != sys.platform
            or value['recovery_contract'] != CONTRACT
            or value['route'] != 'restic-online-v1'
            or set(value['properties']) != REQUIRED_PROPERTIES
            or value['provider'] != dependencies.provider.identity
            or value['verifier'] != dependencies.verifier.identity
            or value['provider'] == value['verifier']):
        raise OSError('closure qualification does not bind supported provider/verifier route')
    return ref


def _validate_closure(evidence, binding, ownership, qualification, freshness):
    if not isinstance(evidence, dict):
        raise OSError('complete current closure evidence required')
    now = time.monotonic()
    times = [ownership['started_monotonic'], evidence.get('started_monotonic'),
             evidence.get('finished_monotonic'), now]
    if (any(type(t) not in (int, float) or not math.isfinite(t) for t in times)
            or not 0 <= times[0] <= times[1] <= times[2] <= times[3]
            or now-times[0] >= freshness):
        raise OSError('closure evidence stale or timing incomplete')
    if (evidence.get('contract_version') != CONTRACT
            or evidence.get('binding_sha256') != digest(canonical(binding))
            or evidence.get('ownership') != ownership
            or evidence.get('qualification') != qualification
            or evidence.get('writer_coverage') != 'complete'
            or evidence.get('descriptor_coverage') != 'complete'
            or evidence.get('unknown_holders') != []
            or evidence.get('remaining_writers') != []
            or evidence.get('closed_registrations') != [key for key, _ in binding['registrations']]
            or evidence.get('closed_scopes') != _scopes(binding)
            or type(evidence.get('current_rss_bytes')) is not int
            or evidence['current_rss_bytes'] < 0):
        raise OSError('exact complete writer/descriptor closure required; unknown holders retain ownership')


@ledger_serialized
@guarded_sample
def _retire(ledger, intent, dependencies, ownership, worker, home):
    """Keep measured maxima, retire membership/lineage/receipt in one transaction."""
    binding = intent['binding']
    qualification = _qualification(dependencies)
    expected = [tuple(row) for row in binding['registrations']]
    if not expected:
        raise OSError('empty registrations cannot establish recovered quiescence')
    scopes = _scopes(binding)
    def unchanged():
        ledger.lease.validate(ledger.repository)
        worker.validate(home.parent/'worker.lock')
        actual = ledger.db.execute("SELECT k,v FROM state WHERE k>='native:' AND k<'native;' ORDER BY k").fetchall()
        if (actual != expected or ledger.native or ledger.required_peer is not None
                or ledger._lineage(binding['lineage']['attempt']) != binding['lineage']):
            raise OSError('recovery registration/completed lineage changed')
    unchanged()
    # No scope containing a still-writing recovery/control owner may be retired.
    for name in scopes:
        path = ledger.safe(name)
        ledger.domain(path)
        if (any(Path(root).is_relative_to(path) for root in ledger.roots)
                or ledger.home.is_relative_to(path) or home.is_relative_to(path)):
            raise OSError('recovery scope includes current control writer; explicit writer migration required')
    evidence = dependencies.provider.observe(binding, ownership)
    _validate_closure(evidence, binding, ownership, qualification, ledger.freshness)
    # This stat walk is independent of provider telemetry. Every positive
    # increment is committed even if verification/retirement subsequently fails.
    measurement = ledger._closed_measurement(scopes)
    # A directory's signature need not change when a retained stdout/log/SQLite
    # inode grows in place after its last sample. Re-measure job controls through
    # this boundary, but never retire them with predecessor native scopes: the
    # recovery acknowledgment and diagnostic writers still use this tree.
    controls = ledger._closed_measurement([home])
    work = 0
    def budget(stage):
        nonlocal work
        work += 1
        ledger.check()
        if work > ledger.max_sample_entries or time.monotonic()-ownership['started_monotonic'] >= ledger.freshness:
            raise SnapshotResourceRefusal('recovery filesystem measurement incomplete/stale: '+stage)
    try:
        for root, anchor in json.loads(ledger.get('config'))['anchors'].items():
            budget('roots')
            if _identity(Path(root)) != anchor:
                raise OSError('recovery filesystem ownership root changed')
        from .allocation_retirement import recurring_guard
        with recurring_guard(ledger):
            ledger._sample_membership(budget, ownership['started_monotonic'])
            members = getattr(ledger,'member_accounting',None)
            if members is not None:
                # OS closure is independently checked again below. Measure the
                # finite unresolved delta without clearing any member intent.
                # A failed member write is unknown effect, not an empty sample.
                roots = ledger.db.execute('SELECT scope FROM member_roots LIMIT 257').fetchall()
                if len(roots)>256:
                    raise OSError('closed member root bound exceeded')
                for (scope,) in roots:
                    budget('closed-member-roots')
                    members._root(scope)
                rows = ledger.db.execute('SELECT scope,paths FROM member_effects LIMIT 257').fetchall()
                if len(rows)>256:
                    raise OSError('closed member effect bound exceeded')
                for scope,paths in rows:
                    for name in json.loads(paths):
                        budget('closed-member-effects')
                        ledger._record(Path(name),ledger.domain(Path(name)))
        # Preserve the ledger's own previous charge; recovery SQL/publication
        # remains covered by the live control writer, never a retired scope.
        own = 0
        for path in ledger.home.iterdir():
            budget('ledger-controls')
            if path.is_file():
                own += allocation(path.stat())
        ledger.put('control_highwater', str(max(own, int(ledger.get('control_highwater') or 0))))
        ledger.db.commit()
    except BaseException:
        ledger.db.commit()  # Measurements remain charged even when closure refuses.
        raise
    free = shutil.disk_usage(ledger.repository).free
    unchanged()
    if dependencies.verifier.verify(evidence, binding, ownership) is not True:
        raise OSError('independent platform closure verification refused')
    _validate_closure(evidence, binding, ownership, qualification, ledger.freshness)
    accepted = time.monotonic()
    totals = ledger.db.execute('SELECT domain,base,growth FROM totals ORDER BY domain').fetchall()
    body = dict(contract_version=CONTRACT, binding=binding, intent_sha256=digest(canonical(intent)),
        original_status=intent['original_status'], ownership=ownership, closure=evidence,
        measurement=dict(closed_scopes=measurement, live_controls=controls, membership_work=work), retained_totals=totals,
        control_highwater=int(ledger.get('control_highwater') or 0), current_free_bytes=free,
        current_rss_bytes=evidence['current_rss_bytes'], accepted_monotonic=accepted,
        historical_rss_peak='unknown', historical_supervision='not-certified-by-recovery',
        execution_outcome='unknown', uncertain_effects=[{'key':key,'registration':json.loads(raw)}
            for key,raw in expected if json.loads(raw).get('command_state') != 'guardian'])
    acknowledgment = canonical(dict(contract_version=CONTRACT, state='recovered-quiescence-retired',
        body_sha256=digest(canonical(body)), predecessor=binding['predecessor'],
        execution_outcome='unknown',
        meaning='Accounting retirement only. Original attempt, checkpoints and uncertainty retained; no execution success, historical RSS, later freshness or payload disposal authority.',
        generated_object=generated_object(kind='lattice-recovered-quiescence-acknowledgment',
            schema_name='lattice-recovered-quiescence-acknowledgment', schema_version=1,
            role='snapshot', subject='backup-recovery:'+binding['execution']+':'+binding['predecessor']['attempt_id'],
            producer_name='lattice-recovered-quiescence', producer_version='1.0.0',
            sources=[binding['request'], binding['predecessor']['launch'],
                source(home/'quiescence-recovery.json')[0], qualification])))
    history, lineage_after = _history(body)
    raw = canonical(dict(body=body, acknowledgment_utf8=acknowledgment.decode(), lineage_after=lineage_after))
    if len(raw) > MAX_RECORD:
        raise OSError('bounded recovery record exceeded; registrations retained')
    key = 'recovered-quiescence:'+binding['predecessor']['attempt_id']
    try:
        ledger.db.execute('BEGIN IMMEDIATE')
        unchanged()
        if ledger.get(key) is not None:
            raise OSError('recovery already committed; use exact acknowledgment recovery')
        ledger.put(key, raw.decode())
        ledger.put('recovered-commit:'+binding['predecessor']['attempt_id'],
            canonical(dict(record_sha256=digest(raw), intent_sha256=digest(canonical(intent)))).decode())
        for row in history:
            ledger.db.execute('INSERT INTO command_history VALUES(?,?,?)', row)
        if history:
            ledger.put('command-lineage:'+lineage_after['attempt'], json.dumps(lineage_after))
        for name, original in expected:
            if ledger.db.execute('DELETE FROM state WHERE k=? AND v=?',(name,original)).rowcount != 1:
                raise OSError('exact recovered registration deletion differs')
        ledger._retire_membership(scopes)
        # Census anchors are no longer live authority. Identity/maxima history
        # remains retained, as do generic control roots and the attempt status.
        for _, original in expected:
            guardian = json.loads(original).get('guardian')
            if guardian is not None:
                ledger.db.execute('DELETE FROM state WHERE k=?',('native-census:'+guardian['settlement_id'],))
        if time.monotonic()-ownership['started_monotonic'] >= ledger.freshness:
            raise SnapshotResourceRefusal('recovered retirement transaction stale')
        ledger.db.commit()
    except BaseException:
        ledger.db.rollback()
        raise
    return raw


def _recover_ack(raw, intent, ledger_home, home, *, publish=True):
    """Stored bytes only, with independent structure/identity/membership checks."""
    record = _decode(raw)
    body = record['body']
    binding = intent['binding']
    ack = _decode(record['acknowledgment_utf8'].encode())
    lookup = _read_state(ledger_home, 'recovered-commit:'+binding['predecessor']['attempt_id'], 1024)
    if lookup is None or _decode(lookup) != dict(record_sha256=digest(raw), intent_sha256=digest(canonical(intent))):
        raise OSError('committed recovery digest/intent differs')
    if (body['contract_version'] != CONTRACT or body['binding'] != binding
            or body['intent_sha256'] != digest(canonical(intent))
            or body['original_status'] != intent['original_status']
            or body['execution_outcome'] != 'unknown'
            or ack['contract_version'] != CONTRACT
            or ack['state'] != 'recovered-quiescence-retired'
            or ack['execution_outcome'] != 'unknown'
            or ack['predecessor'] != binding['predecessor']
            or ack['body_sha256'] != digest(canonical(body))):
        raise OSError('stored recovered acknowledgment body/intent binding differs')
    # Membership must not coexist with a committed retirement. Do not silently
    # interpret empty rows as completion when the named record is absent.
    with closing(sqlite3.connect((ledger_home/'ledger.sqlite3').as_uri()+'?mode=ro', uri=True, timeout=0.1)) as db:
        for key, _ in binding['registrations']:
            if db.execute('SELECT 1 FROM state WHERE k=?',(key,)).fetchone() is not None:
                raise OSError('committed recovery still has unresolved registrations')
        history, lineage_after = _history(body)
        if record['lineage_after'] != lineage_after:
            raise OSError('committed recovered lineage differs')
        for identifier, attempt, encoded in history:
            if db.execute('SELECT attempt,record FROM command_history WHERE id=?',(identifier,)).fetchone() != (attempt, encoded):
                raise OSError('committed recovered command history differs')
        lineage = db.execute('SELECT v FROM state WHERE k=?',('command-lineage:'+lineage_after['attempt'],)).fetchone()
        if (history or binding['lineage']['count']) and (lineage is None or json.loads(lineage[0]) != lineage_after):
            raise OSError('committed command lineage no longer matches retirement')
    receipt = home/'recovered-quiescence-ack.json'
    if not publish:
        if bounded_read(receipt) != record['acknowledgment_utf8'].encode():
            raise OSError('retained recovery acknowledgment differs')
        return record
    publication = publish_bytes(receipt, record['acknowledgment_utf8'].encode())
    return dict(state='recovered-quiescence-acknowledged', publication=publication,
        execution_outcome='unknown', receipt=str(receipt), acknowledgment_sha256=digest(record['acknowledgment_utf8'].encode()),
        redispatched=False)


def recover_before_dispatch(home, request, worker, lease, *, dependencies=None):
    """Actual resume selection: committed acknowledgment precedes ANY launch.

    Returning a recovery result ends this resume request. Unknown native effects
    require independently supported checkpoint/publication reconciliation before
    any later command continuation; accounting closure is never replay authority.
    """
    home = exact_path(home)
    if home.name != request['job_id']:
        raise OSError('recovery request does not name retained job')
    if not isinstance(worker, WorkerOwnership):
        raise OSError('fresh independently acquired worker exclusion required')
    worker.validate(home.parent/'worker.lock')
    lease.validate(request['backend']['repository'])
    if not lease.takeover:
        raise OSError('recovery requires fresh independently acquired repository exclusion')
    repository_acquisition = lease.takeover
    plan = home/'quiescence-recovery.json'
    ledger_home = exact_path(Path(request['backend']['control'])/('allocation-capture-'+request['job_id']))
    if not (ledger_home/'ledger.sqlite3').exists():
        if plan.exists():
            raise OSError('retained recovery ledger missing')
        return None
    if plan.exists():
        intent = _decode(bounded_read(plan, MAX_RECORD))
        _validate_intent(intent, home, request, lease)
    else:
        if not _pending(ledger_home):
            return None
        # The snapshot consumes only this fresh repository acquisition. Its
        # preimages are frozen BEFORE any closure acquisition or redispatch.
        snapshot = native_takeover_snapshot(request['backend']['repository'], request['backend']['control'],
            lease, execution='capture-'+request['job_id'], attempt_id=uuid.uuid4().hex, ledger_home=ledger_home)
        status_ref, status = source(home/'status.json')
        predecessor = _attempt(status['attempt_id'])
        config = _read_state(ledger_home, 'config')
        native_attempt = _read_state(ledger_home, 'native_attempt', 1024)
        if native_attempt is None:
            raise OSError('predecessor registration lineage identity missing')
        attempt = native_attempt.decode()
        lineage_raw = _read_state(ledger_home, 'command-lineage:'+attempt)
        binding = dict(job_id=request['job_id'], execution=snapshot['execution'],
            request=source(home/'request.json')[0], predecessor=dict(attempt_id=predecessor,
                launch=source(home/'attempts'/predecessor/'launch.json')[0]),
            repository=request['backend']['repository'], repository_id=request['backend']['repository_id'],
            repository_identity=list(lease.identity), ledger_home=str(ledger_home),
            ledger_identity=_identity(ledger_home/'ledger.sqlite3'), config_sha256=digest(config),
            baseline=snapshot['baseline'], registrations=snapshot['registrations'],
            lineage=json.loads(lineage_raw) if lineage_raw is not None else dict(attempt=attempt,count=0,head=None))
        intent = dict(contract_version=CONTRACT, binding=binding,
            original_status=dict(source=status_ref, utf8=bounded_read(home/'status.json').decode()))
        intent = _decode(canonical(intent))
        _validate_intent(intent, home, request, lease)
        publish_bytes(plan, canonical(intent))  # Durable pending request, never overwritten.
    key = 'recovered-quiescence:'+intent['binding']['predecessor']['attempt_id']
    committed = _read_state(ledger_home, key)
    if committed is not None:
        return _recover_ack(committed, intent, ledger_home, home)
    _qualification(dependencies)  # Explicit dependency failure before ledger mutation.
    config = json.loads(_read_state(ledger_home, 'config'))
    ownership = dict(worker_acquisition=worker.acquisition, worker_identity=worker.identity,
        repository_acquisition=repository_acquisition, repository_identity=list(lease.identity),
        challenge=uuid.uuid4().hex, started_monotonic=time.monotonic())
    freshness = request.get('limits', {}).get('rss_freshness_seconds', 6.0)
    if type(freshness) not in (int, float) or not math.isfinite(freshness) or freshness <= 0:
        raise OSError('positive finite recovery observation freshness required')
    freshness = min(6.0, freshness)
    with closing(AllocationLedger(ledger_home, roots=config['roots'], execution=config['execution'],
            excluded=config['excluded'], volatile_roots=config.get('volatile_roots', ()),
            lease=lease, repository=request['backend']['repository'], freshness=freshness,
            persistent_journal=(home/'attempts'/intent['binding']['predecessor']['attempt_id']/'finalizer-intent.json').exists())) as ledger:
        # New managed ledgers require the same source/domain and historical
        # coverage adapter at independent-owner recovery. Legacy ledgers retain
        # their original path and are never silently upgraded here.
        from contextlib import ExitStack
        with ExitStack() as accounting:
            managed = ledger.db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('member_roots','recurring_adoption') LIMIT 1").fetchone()
            if ledger.get('inventory-pin') is not None:
                # Reconstruct ONLY the admitted pin. No inventory_step, new
                # successor, baseline migration or source-input validation.
                from .inventory_entry import recovery_entry
                accounting.enter_context(recovery_entry(ledger,request,
                    home/'attempts'/intent['binding']['predecessor']['attempt_id'],worker.fd))
            if managed is not None or ledger.get('inventory-pin') is not None:
                from .installed_accounting import worker_setup
                accounting.enter_context(worker_setup(request,
                    home/'attempts'/intent['binding']['predecessor']['attempt_id'],
                    worker.fd,role='finalizer')(ledger))
            raw = _retire(ledger, intent, dependencies, ownership, worker, home)
    return _recover_ack(raw, intent, ledger_home, home)
