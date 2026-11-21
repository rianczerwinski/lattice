"""Finite finalizer accounting journal, independent of the allocation SQLite DB.

Two fully allocated slots retain positive inode maxima before a replace can
discard an inode. The last writer only overwrites these already charged extents.
This is max(logical, reported blocks) accounting, not APFS exclusive allocation.
No completed tail admits more writes; payload disposal belongs to a later owner.
"""
from .allocation_retirement import before_effect, write_route

from contextlib import contextmanager
from contextvars import ContextVar
import json
import fcntl
import math
import os
from pathlib import Path
import sqlite3
import stat
import time

from .backup_allocation import allocation, birth
from .file_birth import lstat as allocation_lstat, fstat as allocation_fstat
from .durability import sync_file, sync_directory
from .native_settlement import canonical, digest, source
from .snapshot_index import SnapshotResourceRefusal

SLOT = 2 * 1024**2
MAX_MEMBERS = 8192
ACCEPTANCE = 'LatticeFinalizerAcceptance/1.0'
_CURRENT = ContextVar('finalization-tail', default=None)


def current():
    return _CURRENT.get()


def _decode(raw):
    value = json.loads(raw.rstrip(b'\0'))
    if value['sha256'] != digest(canonical(value['body'])):
        raise ValueError('tail slot checksum differs')
    return value


def _accepted_pair(value, records):
    """A commit publishes an already accepted, synchronized provisional slot.

    Checksums alone never upgrade a provisional or legacy complete record.
    Both slots must bind the same decision and the original observation age.
    Monotonic timestamps describe that historical decision, not reader time.
    """
    seal = value.get('acceptance')
    if not isinstance(seal, dict) or set(seal) != {'body', 'sha256'}:
        return False
    decision = seal['body']
    if not isinstance(decision, dict):
        return False
    if seal['sha256'] != digest(canonical(decision)):
        return False
    if (decision.get('contract_version') != ACCEPTANCE
            or decision.get('provisional_sequence') != value['sequence']-1
            or value['body']['phase'] != 'complete'):
        return False
    started, accepted = decision.get('started_monotonic'), decision.get('accepted_monotonic')
    if (any(type(v) not in (int, float) or not math.isfinite(v) for v in (started, accepted))
            or not 0 <= started <= accepted or accepted-started >= 6):
        return False
    provisional = dict(value['body'], phase='commit-pending')
    expected = digest(canonical(provisional))
    return decision.get('provisional_sha256') == expected and any(
        row['sequence'] == decision['provisional_sequence']
        and row['sha256'] == expected and row['body'] == provisional
        and 'acceptance' not in row for row in records)


def read(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info=os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size != 2*SLOT:
            raise OSError('tail arena size differs')
        records = []
        for offset in (0, SLOT):
            try:
                records.append(_decode(os.pread(fd, SLOT, offset)))
            except (ValueError, KeyError, UnicodeError):
                continue  # A torn active slot leaves the previous checkpoint.
        if not records:
            raise OSError('no durable finalizer tail checkpoint')
        value = max(records, key=lambda x: x['sequence'])
        if (Path(path).name == 'finalizer-tail.bin' and value['body']['phase'] == 'complete'
                and not _accepted_pair(value, records)):
            # Read-only compatibility: old complete bytes lack acceptance.
            # Preserve the result as recovery input; never confer authority.
            return dict(value, body=dict(value['body'], phase='commit-pending'))
        return value
    finally:
        os.close(fd)


class Tail:
    def __init__(self, home, attempt_id, *, name='finalizer-tail.bin'):
        self.home, self.attempt_id = Path(home), attempt_id
        self.attempt = self.home/'attempts'/attempt_id
        if name not in {'finalizer-tail.bin', 'payload-retirement.bin'}:
            raise ValueError('unsupported finite control arena')
        self.path = self.attempt/name
        before_effect((self.path, self.path.with_suffix('.init')), 'finalizer.arena-open')
        self.request_ref, self.request = source(self.home/'request.json')
        self.fd = None
        self.accepted = False
        self.committed = False
        self.acceptance_started = None
        self.started = time.monotonic()
        if self.path.exists():
            value = read(self.path)
            self.sequence, self.body = value['sequence'], value['body']
            if (self.body['request'] != self.request_ref
                    or self.body['attempt_id'] != attempt_id):
                raise OSError('tail request/attempt differs')
            self.fd = os.open(self.path, os.O_RDWR | os.O_NOFOLLOW)
            info = os.fstat(self.fd)
            if [info.st_dev, info.st_ino] != self.body['arena_identity']:
                raise OSError('tail arena identity differs')
        else:
            # An interrupted initialization reuses its sole inode. It has never
            # authorized any output, retirement or success.
            import shutil
            limit = self.request.get('limits',{}).get('max_volume_growth_bytes')
            floor = self.request.get('capture_limits',{}).get('min_free_bytes',0)
            if limit is not None and limit<2*SLOT:
                raise SnapshotResourceRefusal('finalizer startup arena exceeds growth budget')
            if shutil.disk_usage(self.home).free<floor+2*SLOT:
                raise SnapshotResourceRefusal('finalizer startup operating reserve breached')
            temporary = self.path.with_suffix('.init')
            self.fd = os.open(temporary, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
            if not stat.S_ISREG(os.fstat(self.fd).st_mode):
                raise OSError('tail initialization is not a regular file')
            self._write(b'\0'*(2*SLOT), 0)
            sync_file(self.fd)
            info = os.fstat(self.fd)
            self.sequence = 0
            self.body = dict(contract_version='LatticeFinalizationTail/1.0',
                request=self.request_ref, attempt_id=attempt_id, phase='startup',
                arena_identity=[info.st_dev,info.st_ino], arena_charge=allocation(info),
                members={}, ledger_control_floor=0, plan=None, result=None)
            self.save()
            os.replace(temporary, self.path)
            sync_directory(self.path.parent)
        if allocation(os.fstat(self.fd)) > self.body['arena_charge']:
            raise OSError('tail arena allocation exceeded prepaid extents')
        if self.body['phase']=='complete':
            # Acceptance survives reopening; durability acknowledgment does not.
            # completed() adopts this exact pair under the finalizer gate.
            if name == 'finalizer-tail.bin':
                self.accepted = True
            else:
                sync_file(self.fd)
                if allocation(os.fstat(self.fd)) > self.body['arena_charge']:
                    raise OSError('completed tail allocation exceeded prepaid extents')
                self.committed = True

    def _write(self, raw, offset):
        while raw:
            count = os.pwrite(self.fd, raw, offset)
            if count <= 0:
                raise OSError('short finalizer journal write')
            raw, offset = raw[count:], offset+count

    @write_route(lambda self, **k: (self.path,), 'finalizer.arena-save')
    def save(self, *, validate=None):
        if self.accepted or self.committed:
            raise OSError('completed finalizer tail is read only')
        if self.path.name == 'finalizer-tail.bin' and self.body['phase'] == 'complete':
            return self._complete(validate)
        sequence = self.sequence+1
        raw = canonical(dict(sequence=sequence,sha256=digest(canonical(self.body)),body=self.body))
        if len(raw) > SLOT:
            if self.body['phase']=='complete':
                self.body['phase']='commit-pending'
            raise SnapshotResourceRefusal('finalizer tail membership capacity exceeded')
        completing = self.body['phase'] == 'complete'
        offset = (sequence%2)*SLOT
        previous = os.pread(self.fd, SLOT, offset)
        try:
            if completing:
                self.fresh()
            self._write(raw.ljust(SLOT,b'\0'), offset)
            sync_file(self.fd)
            if allocation(os.fstat(self.fd)) > self.body['arena_charge']:
                raise OSError('tail arena allocation exceeded prepaid extents')
            if completing:
                self.fresh()
            self.sequence = sequence
            self.committed = completing
        except BaseException:
            self.committed = False
            if completing:
                # Do not let memory's requested phase suppress failure recording.
                self.body['phase'] = 'commit-pending'
                # Preserve the previous readable checkpoint on ordinary sync,
                # allocation and freshness refusals, while exclusion is held.
                self._write(previous, offset)
                sync_file(self.fd)
            raise

    def _complete(self, validate):
        """Prepare -> sync/check -> publish acceptance, within prepaid extents.

        Acceptance finishes BEFORE its publication. The final flush is the
        durability acknowledgment of that decision, not a second acceptance.
        An owner lost there has the usual unacknowledged-commit ambiguity:
        a surviving valid pair is accepted; a missing/torn seal needs a new
        complete observation under exclusion. Durable readers idempotently
        flush an accepted pair before acknowledging it, without reacceptance.
        """
        self.body['phase'] = 'commit-pending'
        if self.acceptance_started is None or validate is None:
            raise OSError('finalizer completion requires current observation and exclusion')
        self.fresh()
        self.save()  # Provisional bytes, sync AND post-sync allocation check.
        provisional_sequence = self.sequence
        provisional_sha = digest(canonical(self.body))
        accepted_body = dict(self.body, phase='complete')
        # Current cancellation, inputs and physical exclusions are checked
        # after the provisional sync. The original acceptance clock continues.
        validate()
        self.fresh()
        decision = dict(contract_version=ACCEPTANCE,
            provisional_sequence=provisional_sequence, provisional_sha256=provisional_sha,
            started_monotonic=self.acceptance_started, accepted_monotonic=time.monotonic())
        value = dict(sequence=provisional_sequence+1, body=accepted_body,
            sha256=digest(canonical(accepted_body)),
            acceptance=dict(body=decision, sha256=digest(canonical(decision))))
        raw = canonical(value)
        if len(raw)>SLOT:
            raise SnapshotResourceRefusal('finalizer acceptance capacity exceeded')
        self.fresh()  # Serialization may not restart or outrun the observation.
        offset = (value['sequence']%2)*SLOT
        previous = os.pread(self.fd, SLOT, offset)
        try:
            # Final linearization: publish the already accepted decision.
            # No policy or freshness acceptance follows this write.
            # The other slot remains the exact synchronized provisional input.
            self._write(raw.ljust(SLOT,b'\0'), offset)
            sync_file(self.fd)
            if allocation(os.fstat(self.fd)) > self.body['arena_charge']:
                raise OSError('completed tail allocation exceeded prepaid extents')
        except Exception:
            # A live failing owner still holds the gate: withdraw publication.
            # Hard owner loss cannot run rollback; recovery examines the pair.
            self._write(previous, offset)
            sync_file(self.fd)
            raise
        self.sequence, self.body, self.committed = value['sequence'], accepted_body, True
        self.accepted = True

    def fresh(self):
        if (self.acceptance_started is not None
                and time.monotonic()-self.acceptance_started >= 6):
            raise SnapshotResourceRefusal('finalizer original measurement stale at commit')

    def close(self):
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None

    @contextmanager
    def activate(self):
        token = _CURRENT.set(self)
        try:
            yield self
        finally:
            _CURRENT.reset(token)

    def measure(self, paths, *, save=True):
        began = time.monotonic()
        stack = list(map(Path,paths)); seen = set()
        while stack:
            if len(seen)+len(stack)>MAX_MEMBERS or time.monotonic()-began>=6:
                raise SnapshotResourceRefusal('finalizer tail measurement incomplete/stale')
            self.fresh()
            path = stack.pop()
            if path in seen:
                continue
            seen.add(path)
            try:
                info = allocation_lstat(path)
            except FileNotFoundError:
                continue
            if not (stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode)):
                raise OSError('unsupported finalizer allocation member: '+str(path))
            if path == self.path or path == self.path.with_suffix('.init'):
                continue  # Its complete prepaid charge is a separate term.
            key = json.dumps([info.st_dev,info.st_ino,birth(info)],separators=(',',':'))
            row = self.body['members'].setdefault(key,dict(amount=0,base=0,domain='control'))
            row['amount'] = max(row['amount'],allocation(info))
            if getattr(self,'ledger_home',None) is not None and path.is_relative_to(self.ledger_home):
                row['ledger_control'] = True
            if len(self.body['members'])>MAX_MEMBERS:
                raise SnapshotResourceRefusal('finalizer retained inode capacity exceeded')
            if stat.S_ISDIR(info.st_mode):
                stack.extend(path/entry.name for entry in os.scandir(path))
        if save:
            self.save()

    def check_policy(self):
        import shutil
        limit = self.request.get('limits',{}).get('max_volume_growth_bytes')
        if limit is not None and self.total()>limit:
            raise SnapshotResourceRefusal('finalizer owned allocation growth budget exceeded')
        floor = self.request.get('capture_limits',{}).get('min_free_bytes',0)
        if shutil.disk_usage(self.home).free<floor:
            raise SnapshotResourceRefusal('finalizer operating reserve breached')

    @write_route(lambda self, path, raw, **k: (Path(path),), 'finalizer.atomic')
    def atomic(self, path, raw, *, immutable=False):
        if self.body['phase'] == 'complete':
            raise OSError('completed finalizer tail is read only')
        if len(raw)>2*1024**2:
            raise OSError('finalizer publication exceeds byte bound')
        path = Path(path)
        allowed = path.is_relative_to(self.home) or path == self.home.parent/'last-good.json'
        if not allowed or path.resolve() != path:
            raise OSError('finalizer publication outside bound control roots')
        self.check_policy()
        if path.exists() and path.read_bytes() == raw:
            sync_directory(path.parent)
            return 'already-present'
        if immutable and path.exists():
            raise OSError('finalizer immutable publication conflicts')
        temporary = path.with_name(path.name+'.finalizer-next')
        # Preserve the old target's final increment before it can disappear.
        self.measure([path])
        fd = os.open(temporary,os.O_WRONLY|os.O_CREAT|os.O_NOFOLLOW,0o600)
        try:
            # A crash retry cannot lose an earlier larger temporary allocation.
            self.measure([temporary])
            with os.fdopen(fd,'wb',closefd=False) as stream:
                stream.write(raw);stream.truncate();stream.flush();sync_file(fd)
            self.measure([temporary])
        finally:
            os.close(fd)
        os.replace(temporary,path)
        sync_directory(path.parent)
        self.measure([path])
        self.check_policy()
        return 'published'

    def ingest_ledger(self, ledger_home):
        """Pin committed growth plus indexed overlap with finite late writers.

        Closed payload inodes stay in the execution ledger. Copying those rows
        into this finite control arena imposes an archive-size ceiling. Totals
        are maintained in the same FULL transactions as positive inode maxima;
        exact overlap lookups prevent double charging controls already in both.
        The caller holds independent worker/repository exclusion after H6.
        """
        dbpath = Path(ledger_home)/'ledger.sqlite3'
        if not dbpath.exists():
            return False
        db = sqlite3.connect(dbpath.as_uri()+'?mode=ro',uri=True,timeout=0.1)
        try:
            db.execute('BEGIN')
            if db.execute("SELECT 1 FROM state WHERE k>='native:' AND k<'native;' LIMIT 1").fetchone():
                raise OSError('successful capture still has registered native owners')
            values = dict(db.execute("SELECT k,v FROM state WHERE k IN ('phase','baseline','config','control_highwater')"))
            if values.get('phase')!='sealed':
                raise OSError('finalizer requires sealed original allocation baseline')
            config = json.loads(values['config'])
            identity = [dbpath.stat().st_dev,dbpath.stat().st_ino]
            binding = dict(identity=identity,baseline=values['baseline'],execution=config['execution'])
            if config['execution']!='capture-'+self.request['job_id']:
                raise OSError('finalizer execution ledger differs')
            old = self.body.get('ledger_growth_binding')
            if old is not None and old!=binding:
                raise OSError('finalizer original growth ledger changed')
            from .backup_attribution import DOMAINS
            totals = db.execute('SELECT domain,growth FROM totals ORDER BY domain LIMIT ?', (len(DOMAINS)+1,)).fetchall()
            if ([row[0] for row in totals]!=sorted(DOMAINS)
                    or any(type(amount) is not int or amount<0 for _,amount in totals)):
                raise OSError('complete committed allocation totals required')
            total = sum(amount for _,amount in totals)
            if total<self.body.get('ledger_growth_floor',0):
                raise OSError('committed execution growth decreased')
            overlaps = {}
            # Finite controls only: no retained payload row scan or materialization.
            for key in self.body['members']:
                dev,ino,born = json.loads(key)
                row = db.execute('SELECT amount FROM growth WHERE dev=? AND ino=? AND birth=?',(dev,ino,born)).fetchone()
                overlaps[key] = row[0] if row else 0
            arena = self.body['arena_identity']
            arena_row = db.execute('SELECT amount FROM growth WHERE dev=? AND ino=? AND birth=?',
                (*arena,birth(allocation_fstat(self.fd)))).fetchone()
            self.body.update(ledger_growth_binding=binding,ledger_growth_floor=total,
                ledger_overlap=overlaps,ledger_arena_overlap=arena_row[0] if arena_row else 0,
                ledger_identity=identity,
                ledger_control_floor=max(self.body['ledger_control_floor'],int(values.get('control_highwater',0))))
        finally:
            db.close()
        self.save()
        return True

    def total(self):
        if 'ledger_growth_floor' not in self.body:
            return self.body['arena_charge']+sum(max(0,r['amount']-r['base']) for r in self.body['members'].values())
        overlap = self.body['ledger_overlap']
        return (self.body['ledger_growth_floor']
            + max(0,self.body['arena_charge']-self.body.get('ledger_arena_overlap',0))
            + sum(max(0,r['amount']-r['base']-overlap.get(key,0))
                  for key,r in self.body['members'].items()))

    def accept(self, ledger_home):
        import shutil
        import resource
        import sys
        # One original clock covers RSS, SQL ingestion, all stat walks and syncs.
        # A second call may take a new complete observation; substeps may not.
        self.acceptance_started = time.monotonic()
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        rss = int(rss if sys.platform == 'darwin' else rss*1024)
        self.body['rss_highwater'] = max(self.body.get('rss_highwater',0),rss)
        maximum = self.request['limits'].get('max_rss_bytes')
        if maximum is not None and self.body['rss_highwater']>maximum:
            raise SnapshotResourceRefusal('finalizer RSS budget exceeded')
        if time.monotonic()-self.started>self.request['limits']['wall_seconds']+30:
            raise SnapshotResourceRefusal('finalizer wall-time budget exceeded')
        self.ingest_ledger(ledger_home)
        # SQLite is closed; PERSIST retains its last journal for this stat walk.
        self.ledger_home=Path(ledger_home)
        self.measure([self.home,self.ledger_home])
        info=allocation_lstat(self.home.parent)
        key=json.dumps([info.st_dev,info.st_ino,birth(info)],separators=(',',':'))
        row=self.body['members'].setdefault(key,dict(amount=0,base=0,domain='control'))
        row['amount']=max(row['amount'],allocation(info))
        self.save()
        own=sum(max(0,r['amount']-r['base']) for r in self.body['members'].values() if r.get('ledger_control'))
        growth=self.total()+max(0,self.body['ledger_control_floor']-own)
        # Keep whichever is larger: historical own-control floor or the exact
        # retained inode maxima. Neither deletion nor retry grants credit.
        limit=self.request['limits'].get('max_volume_growth_bytes')
        if limit is not None and growth>limit:
            raise SnapshotResourceRefusal('finalizer owned allocation growth budget exceeded')
        free=shutil.disk_usage(self.request['backend']['repository']).free
        if free<self.request['capture_limits']['min_free_bytes']:
            raise SnapshotResourceRefusal('finalizer operating reserve breached')
        self.fresh()
        return dict(growth_bytes=growth,free_bytes=free,basis='retained positive inode maxima plus conservative historical control floor')


def completed(home, attempt_id, *, _gate_fd=None):
    """Acknowledge durability of an accepted pair under the finalizer gate.

    read() only observes acceptance. Each new reader flushes the same inode;
    only an active owner may reuse its in-memory completed acknowledgment.
    No timestamp, acceptance or extra persistence marker is manufactured.
    """
    active = current()
    if active is not None and active.home == Path(home) and active.attempt_id == attempt_id:
        if not active.accepted or active.body['phase']!='complete':
            return None
        record = read(active.path)
        if record['sequence'] != active.sequence or record['body'] != active.body:
            raise OSError('accepted finalizer pair changed before durable adoption')
        _completed_authority(Path(home), attempt_id, active.body, active.fd)
        if not active.committed:
            sync_file(active.fd)
            _completed_authority(Path(home), attempt_id, active.body, active.fd)
            active.committed = True
        return active.body
    path=Path(home)/'attempts'/attempt_id/'finalizer-tail.bin'
    if not path.exists():
        return None
    # Readers contend on the writer's exact gate. Synchronization preserves
    # existing acceptance; pending bytes never enter the durability barrier.
    gate=_gate_fd if _gate_fd is not None else os.open(path.parent/'finalizer.lock',os.O_RDONLY|os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(gate,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            return None
        body=read(path)['body']
        if body['request'] != source(Path(home)/'request.json')[0] or body['attempt_id']!=attempt_id:
            raise OSError('completed tail request/attempt differs')
        if body['phase']!='complete':
            return None
        fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW)
        try:
            _completed_authority(Path(home), attempt_id, body, fd)
            sync_file(fd)
            _completed_authority(Path(home), attempt_id, body, fd)
        finally:
            os.close(fd)
        return body
    finally:
        if _gate_fd is None:
            os.close(gate)


def _completed_authority(home, attempt_id, body, fd):
    """Verify current bindings without changing historical acceptance."""
    info=os.fstat(fd)
    named=(home/'attempts'/attempt_id/'finalizer-tail.bin').lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_size!=2*SLOT
            or not stat.S_ISREG(named.st_mode)
            or [named.st_dev,named.st_ino]!=[info.st_dev,info.st_ino]
            or [info.st_dev,info.st_ino]!=body['arena_identity']
            or allocation(info)>body['arena_charge']):
        raise OSError('completed tail allocation/identity differs')
    if body['request']!=source(home/'request.json')[0] or body['attempt_id']!=attempt_id:
        raise OSError('completed tail request/attempt differs')
    if body['result'].get('success_published'):
        from .backup_finalization import normal_candidate
        plan=body['plan'];attempt=home/'attempts'/attempt_id
        if (normal_candidate(home,attempt_id)!=plan['candidate']
                or source(attempt/'supervisor-outcome.json')[0]!=plan['supervisor']
                or source(attempt/'result.json')[0]!=plan['receipt']
                or source(home/'recovered-quiescence-ack.json')[0]!=plan['retirement']):
            raise OSError('completed tail publication authority changed')
