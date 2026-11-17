"""Historical native-retirement evidence and byte-exact acknowledgment.

This module never samples, reconciles, starts commands or grants import success.
SQLite's existing FULL retirement transaction owns the evidence. Publication
uses the existing file/directory durability primitives under caller exclusion.
"""
from .allocation_retirement import before_effect, write_route

from contextlib import closing
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import stat
import time

from .canonical import generated_object
from .durability import sync_file, sync_directory

CONTRACT = 'LatticeNativeSettlement/1.1'
# The existing takeover snapshot is capped at 1 MiB. Allow its full preimages,
# policy/parent evidence and encoded acknowledgment, refusing before retirement
# rather than truncating any evidence. Each external control input stays 2 MiB.
MAX_RECORD = 4 * 1024**2
MAX_CONTROL = 2 * 1024**2


def canonical(value):
    return (json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)+'\n').encode('utf-8')


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def exact_path(name):
    path = Path(name)
    if not path.is_absolute() or path.resolve() != path:
        raise OSError('settlement path must be absolute and unredirected: '+str(path))
    return path


def bounded_read(path, limit=MAX_CONTROL):
    path = exact_path(path)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
            raise OSError('settlement input is not a bounded regular file')
        raw = stream.read(limit+1)
    if len(raw) > limit:
        raise OSError('settlement input exceeds byte bound')
    return raw


def source(path):
    path = exact_path(path)
    raw = bounded_read(path)
    return {'ref':str(path), 'revision':None, 'sha256':digest(raw)}, json.loads(raw)


@write_route(lambda path, raw: (Path(path),), 'native.settlement-publication')
def publish_bytes(path, raw):
    """Same bytes on normal/recovery paths; an existing conflict never changes.

    Caller holds worker exclusion and a fresh repository description. The
    deterministic temporary path can be rewritten after an interrupted write.
    An already visible exact receipt is synchronized again, never rewritten.
    """
    from .finalization_tail import current
    tail = current()
    if tail is not None:
        return tail.atomic(path, raw, immutable=True)
    path = exact_path(path)
    if len(raw) > MAX_RECORD:
        raise OSError('settlement publication exceeds byte bound')
    if path.exists():
        if bounded_read(path, MAX_RECORD) != raw:
            raise OSError('settlement acknowledgment bytes conflict')
        with path.open('rb') as stream:
            sync_file(stream.fileno())
        sync_directory(path.parent)
        return 'already-present'
    temporary = exact_path(path.with_name(path.name+'.next'))
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'wb') as stream:
        stream.write(raw)
        stream.flush()
        sync_file(stream.fileno())
    os.replace(temporary, path)
    sync_directory(path.parent)
    return 'published'


def validate_policy_observation(value, policy, accepted):
    """Reject missing historical readings; recovery must never manufacture them."""
    fields = {'growth_bytes', 'free_bytes', 'rss_peak_bytes',
              'started_monotonic', 'finished_monotonic'}
    if not isinstance(value, dict) or set(value) != fields:
        raise OSError('complete final policy observations required')
    if any(type(value[k]) is not int or value[k] < 0
           for k in ('growth_bytes', 'free_bytes', 'rss_peak_bytes')):
        raise OSError('invalid final policy byte readings')
    times = [value['started_monotonic'], value['finished_monotonic'], accepted]
    if (any(type(t) not in (int, float) or not math.isfinite(t) for t in times)
            or not 0 <= times[0] <= times[1] <= times[2]):
        raise OSError('invalid final policy observation timing')
    if (value['growth_bytes'] > policy['growth_bytes']
            or value['free_bytes'] < policy['free_floor_bytes']
            or value['rss_peak_bytes'] > policy['rss_bytes']):
        raise OSError('final policy observations violate recorded policy')


def retirement_record(ledger, takeover, guardian, context, observation, accepted, policy_observation):
    """Freeze the complete record before the transaction can delete any row."""
    if (context is None or context.get('contract_version') != CONTRACT
            or context['execution'] != ledger.execution or context['baseline'] != ledger.baseline
            or context['repository'] != str(ledger.repository)
            or context['ledger_home'] != str(ledger.home)
            or context['policy_sha256'] != digest(canonical(context['policy']))
            or context['binding']['sha256'] != context['predecessor_binding_sha256']
            or context['terminal_evidence']['sha256'] != digest(context['terminal_utf8'].encode('utf-8'))):
        raise OSError('complete exact settlement context required')
    validate_policy_observation(policy_observation, context['policy'], accepted)
    parent = context['parent_boundary']
    if (parent['guardian'] != guardian or parent['reaped'] is not True
            or type(parent['returncode']) is not int or parent['pgid'] != guardian['pgid']
            or parent['cleanup']['termination_uncertain'] is not False
            or parent['cleanup']['errors'] or parent['cleanup']['remaining']):
        raise OSError('recorded owning-parent boundary differs')
    info = (ledger.home/'ledger.sqlite3').stat()
    body = dict(contract_version=CONTRACT, execution=ledger.execution, baseline=ledger.baseline,
        repository=str(ledger.repository), repository_identity=list(ledger.lease.identity),
        ledger_home=str(ledger.home), ledger_identity=[info.st_dev, info.st_ino],
        settlement_id=guardian['settlement_id'], acquisition=takeover['acquisition'],
        attempt_id=takeover['attempt_id'], takeover=takeover, guardian=guardian,
        context=context, observation=observation, policy_observation=policy_observation,
        policy_accepted_monotonic=accepted)
    body_sha = digest(canonical(body))
    acknowledgment = dict(contract_version=CONTRACT, state='native-registrations-retired',
        settlement_id=body['settlement_id'], acquisition=body['acquisition'],
        retirement_body_sha256=body_sha, execution=body['execution'], baseline=body['baseline'],
        registration_count=len(takeover['registrations']),
        observation_sha256=digest(canonical(observation)),
        policy_accepted_monotonic=accepted,
        meaning='Exact native registration retirement only; no later freshness, lease-release or import-success claim.',
        generated_object=generated_object(kind='lattice-native-settlement-acknowledgment',
            schema_name='lattice-native-settlement-acknowledgment', role='snapshot',
            subject='native-settlement:'+ledger.execution+':'+guardian['settlement_id'],
            producer_name='lattice-native-settlement', producer_version='1.0.0',
            sources=[context[k] for k in ('binding','request','supervision','activation','terminal_evidence')]))
    result = dict(body=body, body_sha256=body_sha,
        acknowledgment_utf8=canonical(acknowledgment).decode('utf-8'))
    raw = canonical(result)
    if len(raw) > MAX_RECORD:
        raise OSError('native retirement evidence exceeds byte bound; registrations retained')
    return raw


def read_retirement(home, lease, repository, *, settlement_id, acquisition, record_sha256):
    """Exact primary-key lookup, read-only and bounded; no census or takeover."""
    lease.validate(repository)
    if not lease.takeover:
        raise OSError('acknowledgment recovery requires newly acquired repository exclusion')
    path = exact_path(Path(home)/'ledger.sqlite3')
    began = time.monotonic()
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro', uri=True, timeout=0.1)) as db:
        db.set_progress_handler(lambda: int(time.monotonic()-began >= 6.0), 1000)
        def get(key, limit):
            row = db.execute('SELECT substr(v,1,?),length(CAST(v AS BLOB)) FROM state WHERE k=?',
                             (limit+1,key)).fetchone()
            if row is None or row[1] > limit:
                raise OSError('named bounded retirement record unavailable; legacy evidence insufficient')
            return row[0].encode('utf-8')
        db.execute('BEGIN')  # Both keys belong to the same read snapshot.
        lookup = json.loads(get('native-settlement:'+settlement_id, 1024))
        if lookup != dict(acquisition=acquisition, record_sha256=record_sha256):
            raise OSError('settlement stable ID/acquisition/record binding differs')
        raw = get('native-reconciled:'+acquisition, MAX_RECORD)
        config = json.loads(get('config', MAX_CONTROL))
        baseline = get('baseline', 128).decode('utf-8')
        phase = get('phase', 128).decode('utf-8')
    if time.monotonic()-began >= 6.0 or digest(raw) != record_sha256:
        raise OSError('named retirement record stale read or digest differs')
    record = json.loads(raw)
    body = record['body']
    info = path.stat()
    if (body['contract_version'] != CONTRACT or phase != 'sealed'
            or config['execution'] != body['execution'] or baseline != body['baseline']
            or body['settlement_id'] != settlement_id
            or body['acquisition'] != acquisition or body['ledger_home'] != str(Path(home))
            or body['repository'] != str(Path(repository))
            or body['repository_identity'] != list(lease.identity)
            or body['ledger_identity'] != [info.st_dev,info.st_ino]
            or digest(canonical(body)) != record['body_sha256']):
        raise OSError('retirement schema/body/physical identity differs')
    validate_policy_observation(body.get('policy_observation'), body['context']['policy'],
                                body['policy_accepted_monotonic'])
    acknowledgment = json.loads(record['acknowledgment_utf8'])
    if acknowledgment['retirement_body_sha256'] != record['body_sha256']:
        raise OSError('stored acknowledgment retirement binding differs')
    return record, raw
