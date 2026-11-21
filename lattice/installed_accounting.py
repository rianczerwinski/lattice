"""Managed-worker accounting assembly under the existing closure authority.

The independent qualification is consumed, never minted here. Its allocation
extension binds the writer source closure and exact cooperative mutation domain.
Historical adoption is metadata work before the first sample; current capture
members use the already durable execution ledger. Shared inventory is supplied by the pre-open entry adapter.
"""
from contextlib import ExitStack, closing, contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat

from .allocation_coverage import CoverageChanged, WriterCoverage, family
from .allocation_members import MemberAccounting
from .allocation_retirement import RecurringRetirement, route_coverage
from .native_settlement import canonical, digest, source
from .file_birth import lstat as allocation_lstat


# Exact relevant modules, rather than the whole package revision. Changes to an
# unrelated model catalog do not invalidate accounting qualification. The parent
# qualifies this declared closure, including native/late writers, independently.
SOURCES = frozenset(('protected_integrity', 'snapshot', 'verifier_workspace', 'protected_recovery', 'restore_custody', 'backup_recovery', 'cli', 'allocation_inventory', 'inventory_entry', 'installed_accounting', 'allocation_members',
    'allocation_retirement', 'allocation_coverage', 'backup_allocation', 'file_birth',
    'backup_worker', 'backup_repository', 'snapshot_capture', 'snapshot_index',
    'snapshot_repository', 'repository_online', 'repository_checkpoint',
    'repository_backup', 'repository_verification', 'repository_operation',
    'payload_scratch', 'payload_retirement', 'backup_finalization',
    'finalization_tail', 'native_lifecycle', 'native_settlement',
    'recovered_quiescence', 'launchd_backup', 'launchd_closure', 'durability',
    'canonical', 'snapshot_verification', 'backup_attribution'))
CONTRACT = 'LatticeInstalledAllocation/1.0'


def sqlite_family(path):
    path = Path(path)
    return (path, *(Path(str(path)+suffix) for suffix in ('-journal','-wal','-shm')))


def preopen_family(ledger, paths):
    """Retain original bases/maxima before open, recovery, migration or close.

    No sampler, resource callback, directory walk or measured-DB SQL reentry.
    Absent names retain finite mutable watches so later creation is charged.
    """
    paths = tuple(map(Path, paths))
    if len(paths) > 32:
        raise OSError('finite SQLite/control family required')
    shared_preopen = getattr(ledger, 'preopen_family', None)
    if shared_preopen is not None:
        return shared_preopen(paths)
    with ledger.observation(), ledger.serialized():
        if ledger.get('phase') != 'sealed':
            raise OSError('SQLite writer requires synchronized original baseline')
        ledger._flush()
        for path in paths:
            ledger.safe(path)
            domain = ledger.domain(path)
            try:
                info = allocation_lstat(path)
            except FileNotFoundError:
                info = None
            if info is not None:
                if not (stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode)):
                    raise OSError('special/redirected SQLite family member')
                ledger._record(path,domain,mutable=True,info=info)
            ledger.db.execute('INSERT OR REPLACE INTO state VALUES(?,?)',
                ('watch:'+str(path),json.dumps(dict(domain=domain,tree=False))))
        ledger.db.commit()


def _identity(path):
    path = Path(path)
    if not path.is_absolute() or path.resolve() != path:
        raise OSError('accounting domain must be absolute and unredirected')
    info = path.stat()
    return [info.st_dev,info.st_ino]


class InstalledQualifier:
    def __init__(self, ledger, request, attempt, worker_fd, *, role):
        from .backup_finalization import recovery_dependencies
        from .recovered_quiescence import _qualification
        from .launchd_backup import bound
        self.ledger, self.request, self.attempt = ledger,request,Path(attempt)
        self.home, self.worker_fd, self.role = self.attempt.parent.parent,worker_fd,role
        self.live = set()
        self.history = {}
        self.history_checks = {}
        self.lineages = _LineageCache(lambda: self.ledger.check())
        if role not in ('supervisor','capture','finalizer'):
            raise OSError('unsupported installed accounting writer role')
        launch = source(self.attempt/'launch.json')[1]
        if launch.get('lifetime_route') != 'launchd-foreground-v1':
            raise CoverageChanged('legacy worker lacks installed accounting mediation')
        if role == 'finalizer':
            # H6 uses the finalizer's runtime-only source boundary. Immutable
            # dispatch, backend, qualification and live exclusion still bind.
            bound(self.home,self.attempt.name,require_source=False)
        else:
            bound(self.home,self.attempt.name)
        intent = source(self.attempt/'finalizer-intent.json')[1]
        if intent['request'] != source(self.home/'request.json')[0] or intent['attempt_id'] != self.attempt.name:
            raise OSError('accounting finalizer/request binding differs')
        self.reference = _qualification(recovery_dependencies(self.home,intent['qualification']))
        actual_reference,document = source(self.reference['ref'])
        if actual_reference!=self.reference:
            raise CoverageChanged('independent accounting qualification changed at entry')
        admission = document.get('allocation_accounting')
        if not isinstance(admission,dict) or admission.get('contract_version') != CONTRACT:
            raise CoverageChanged('independent installed allocation qualification missing')
        from .production_writer_boundary import admission as writer_admission
        writer_admission(request.get('consumer', {}).get('configuration', {}), qualification=self.reference)
        self.admission = admission
        self.domain = dict(repository=str(ledger.repository),
            repository_identity=list(ledger.lease.identity),control=request['backend']['control'],
            control_identity=_identity(request['backend']['control']),
            worker_root=str(self.home.parent),worker_identity=_identity(self.home.parent/'worker.lock'))
        if admission.get('domain') != self.domain:
            raise CoverageChanged('installed accounting qualification domain differs')
        if admission.get('legacy_coexistence') != 'all-relevant-launchers-mediated-or-excluded':
            raise CoverageChanged('legacy writer coverage unresolved; domain remains invalid')
        expected = admission.get('sources',{})
        if set(expected) != {name+'.py' for name in SOURCES}:
            raise CoverageChanged('installed accounting source closure incomplete')
        package = Path(__file__).resolve().parent
        for name,value in expected.items():
            if hashlib.sha256((package/name).read_bytes()).hexdigest() != value:
                raise CoverageChanged('qualified accounting source changed: '+name)
        self.source_sha = digest(canonical(expected))
        rows = admission.get('closed_scopes',[])
        if not isinstance(rows,list):
            raise CoverageChanged('bounded closed-history qualification required')
        for item in rows:
            scope = str(Path(item['scope']))
            if scope in self.history or Path(scope).is_relative_to(self.home):
                raise CoverageChanged('duplicate/current history scope')
            self.history[scope] = item
        self._ownership(ledger.lease)

    def close_readers(self):
        self.lineages.close()

    def _ownership(self, lease):
        lease.validate(self.ledger.repository)
        opened = os.fstat(self.worker_fd)
        named = (self.home.parent/'worker.lock').stat()
        if (not stat.S_ISREG(opened.st_mode) or [opened.st_dev,opened.st_ino] != self.domain['worker_identity']
                or (opened.st_dev,opened.st_ino)!=(named.st_dev,named.st_ino)):
            raise CoverageChanged('live worker exclusion differs')
        fcntl.flock(self.worker_fd,fcntl.LOCK_EX|fcntl.LOCK_NB)

    def _binding(self, scope):
        return dict(contract_version=CONTRACT,scope=str(scope),execution=self.ledger.execution,
            baseline=self.ledger.baseline,domain=self.domain,qualification=self.reference,
            source_sha256=self.source_sha)

    def validate(self, binding, lease):
        self._ownership(lease)
        base = self._binding(binding['scope'])
        if any(binding.get(key)!=value for key,value in base.items()):
            return False
        # Sources and independent admission are read once at process entry,
        # under the installed immutable-runtime contract. No per-file rehash.
        if binding.get('kind') == 'capture':
            self._capture_path(Path(binding['scope']))
            return True
        return (binding.get('kind')=='history' and binding['scope'] in self.history_checks
            and self.history_checks[binding['scope']] == binding.get('closure'))

    def _capture_path(self, scope):
        parent = Path(self.request['backend']['control'])/('online-'+self.request['job_id'])
        if scope.parent != parent or not re.fullmatch(r'\.lattice-online-[0-9a-f]{32}',scope.name):
            raise CoverageChanged('capture writer outside exact ordinary job')

    def capture_scope(self, scope, lease):
        self._ownership(lease)
        self._capture_path(scope)
        if self.role != 'capture':
            raise CoverageChanged('supervisor cannot own capture member writes')
        self.live.add(str(scope))
        return dict(self._binding(scope),kind='capture',writer_attempt=self.attempt.name,
            writer_pid=os.getpid())

    def close(self, binding, revision, lease):
        # The concrete writer boundaries close target file handles before
        # settling their committed effects. Native commands never receive this
        # staging tree as a write target. MemberAccounting additionally requires
        # no pending effects and durably freezes the root before paging closure.
        return (self.role=='capture' and str(binding['scope']) in self.live
            and type(revision) is int and revision>0 and self.validate(binding,lease))

    def _recovered(self, binding):
        """Consume existing independently committed H6 proof, never terminal state."""
        from .recovered_quiescence import _validate_intent, _read_state, _recover_ack, _decode
        intent = source(self.home/'quiescence-recovery.json')[1]
        ledger_home = _validate_intent(intent,self.home,self.request,self.ledger.lease)
        predecessor = intent['binding']['predecessor']['attempt_id']
        if predecessor != binding['writer_attempt'] or predecessor == self.attempt.name:
            raise CoverageChanged('member recovery lacks exact independently closed predecessor')
        if intent['binding']['baseline'] != self.ledger.baseline:
            raise CoverageChanged('member recovery would change original baseline')
        raw = _read_state(ledger_home,'recovered-quiescence:'+predecessor)
        if raw is None:
            raise CoverageChanged('member recovery has no committed H6 retirement')
        _decode(raw)
        _recover_ack(raw,intent,ledger_home,self.home,publish=False)

    def recover(self, binding, effect, lease):
        if self.role!='capture' or not self.validate(binding,lease):
            return False
        self._recovered(binding)
        self.live.add(binding['scope'])
        return True

    def reopen(self, binding, lease):
        if self.role!='capture' or not self.validate(binding,lease):
            return False
        if binding['scope'] not in self.live:
            self._recovered(binding)
            self.live.add(binding['scope'])
        return True

    def rebind(self, binding, lease):
        if not self.reopen(binding,lease):
            raise CoverageChanged('capture replacement lacks qualified predecessor closure')
        return dict(binding,writer_attempt=self.attempt.name,writer_pid=os.getpid())

    def closed_scope(self, scope, lease):
        """Finalizer acceptance plus current exclusion; disposal is a late writer."""
        from .finalization_tail import completed
        from .recovered_quiescence import _validate_intent, _read_state, _recover_ack, _scopes
        self._ownership(lease)
        roots=[Path(root) for root in self.history if Path(scope).is_relative_to(root)]
        root=max(roots,key=lambda p:len(p.parts)) if roots else None
        item=self.history.get(str(root)) if root is not None else None
        if item is None:
            raise CoverageChanged('unclassified legacy scope retains conservative scan')
        scope=root
        home = Path(item['home'])
        if home.parent != self.home.parent or home==self.home:
            raise CoverageChanged('historical worker outside qualified exclusion domain')
        tail = completed(home,item['attempt_id'])
        if tail is None:
            raise CoverageChanged('historical finalizer has not independently closed')
        old_request = source(home/'request.json')[1]
        if (old_request['backend']['repository'] != str(self.ledger.repository)
                or old_request['backend']['control'] != self.request['backend']['control']):
            raise CoverageChanged('historical mutation domain differs')
        intent = source(home/'quiescence-recovery.json')[1]
        old_ledger = _validate_intent(intent,home,old_request,lease)
        predecessor = intent['binding']['predecessor']['attempt_id']
        if predecessor != item['attempt_id']:
            raise CoverageChanged('historical predecessor differs')
        raw = _read_state(old_ledger,'recovered-quiescence:'+predecessor)
        if raw is None:
            raise CoverageChanged('historical native closure missing')
        _recover_ack(raw,intent,old_ledger,home,publish=False)
        # Completed tails explicitly do not cover subsequent payload disposal.
        # Its current worker/repository descriptions are excluded by this job;
        # the bound installed route must still admit no unfinished disposal.
        if tail['result'].get('success_published'):
            from .payload_retirement import status
            disposal = status(home,predecessor)
            if disposal.get('state')!='retired' or disposal.get('effect_intent') is not None:
                raise CoverageChanged('historical payload retirement remains a late writer')
        allowed = set(_scopes(intent['binding']))
        allowed.update(self.lineages.scopes(old_ledger,predecessor,intent['binding']['execution'],intent['binding']['baseline']))
        control = Path(old_request['backend']['control'])
        allowed.update(str(control/(prefix+old_request['job_id'])) for prefix in ('online-','checkpoint-','allocation-capture-'))
        if str(scope) not in allowed:
            raise CoverageChanged('scope lacks exact historical owner authority')
        closure = dict(request=source(home/'request.json')[0],
            recovered=source(home/'recovered-quiescence-ack.json')[0],
            finalizer_attempt=predecessor,tail_identity=tail['arena_identity'])
        if closure != item.get('closure'):
            raise CoverageChanged('independent closed-history inputs differ')
        self.history_checks[str(scope)] = closure
        return dict(self._binding(scope),kind='history',closure=closure,
            barriers=self.retirement._barriers(str(scope)))


class _LineageCache:
    """Verified completed chains, scoped to one live qualifier.

    Keep a read-only connection per owning ledger so SQLite data_version is
    comparable across calls, including WAL commits. Each call ends its read
    transaction; no stale read snapshot is held between roots. Any database
    commit conservatively invalidates that ledger's results. The named inode
    also binds replacement; arbitrary same-user tampering is not certified.
    """
    def __init__(self, check):
        self.check = check
        self.ledgers = {}

    def close(self):
        for _, db, _ in self.ledgers.values():
            db.close()
        self.ledgers.clear()

    def scopes(self, ledger_home, attempt, execution, baseline):
        import sqlite3
        self.check()
        path = Path(ledger_home)/'ledger.sqlite3'
        info = path.stat()
        identity = (info.st_dev, info.st_ino)
        key = str(path)
        cached = self.ledgers.get(key)
        if cached is None or cached[0] != identity:
            if cached is not None:
                cached[1].close()
            db = sqlite3.connect(path.as_uri()+'?mode=ro', uri=True)
            cached = (identity, db, {})
            self.ledgers[key] = cached
        _, db, results = cached
        db.execute('BEGIN')
        try:
            version = db.execute('PRAGMA data_version').fetchone()[0]
            raw = db.execute('SELECT v FROM state WHERE k=?', ('command-lineage:'+attempt,)).fetchone()
            snapshot = (version, raw)
            owner = (attempt, execution, baseline)
            prior = results.get(owner)
            if prior is not None and prior[0] == snapshot:
                return prior[1]
            # A refused revalidation must never leave an eligible old result.
            results.pop(owner, None)
            result = _completed_scopes(db, attempt, execution, baseline, raw, self.check)
            results[owner] = (snapshot, result)
            return result
        finally:
            db.rollback()


def _completed_scopes(db, attempt, execution, baseline, raw, check):
    tip=json.loads(raw[0]) if raw else dict(attempt=attempt,count=0,head=None)
    rows={};cursor=''
    while True:
        check()
        page=db.execute('SELECT id,record FROM command_history WHERE attempt=? AND id>? ORDER BY id LIMIT 256',(attempt,cursor)).fetchall()
        if not page:break
        for identifier,record in page:
            item=json.loads(record);command=item['command']
            if (command.get('attempt_id')!=attempt or command.get('execution')!=execution
                    or command.get('baseline')!=baseline or command.get('registration_id')!=identifier):
                raise CoverageChanged('completed command owner/baseline lineage differs')
            rows[digest(record.encode())]=item
        cursor=page[-1][0]
    result=set();seen=set()
    while tip['count']:
        if len(seen)%256 == 0:
            check()
        head=tip['head']
        if head in seen or head not in rows:
            raise CoverageChanged('completed command lineage missing/cyclic')
        seen.add(head);item=rows[head];previous=item['previous']
        if previous.get('attempt')!=attempt or previous.get('count')!=tip['count']-1:
            raise CoverageChanged('completed command lineage count differs')
        result.update(item['command'].get('scopes',[item['command']['home']]))
        tip=previous
    if tip!={'attempt':attempt,'count':0,'head':None} or len(seen)!=len(rows):
        raise CoverageChanged('completed command lineage incomplete/unlinked')
    return frozenset(result)


def close_history_writers(coverage, scope, binding, qualifier):
    from .allocation_coverage import Registration
    qualifier._ownership(coverage.lease)
    if qualifier.validate(binding,coverage.lease) is not True:
        raise CoverageChanged('historical closure binding lost before writer closure')
    prefix = str(scope).rstrip('/')+'/'
    tokens = set()
    with coverage._transaction():
        rows = coverage.db.execute('SELECT token FROM wc_scopes WHERE path>=? AND path<? LIMIT 257',
            (prefix,prefix[:-1]+'0')).fetchall()
        for parent in (Path(scope),*Path(scope).parents):
            rows.extend(coverage.db.execute('SELECT token FROM wc_scopes WHERE path=? LIMIT 257',(str(parent),)).fetchall())
            if len(rows)>256:
                raise CoverageChanged('historical writer closure exceeds bounded overlap')
        tokens.update(row[0] for row in rows)
        captured = []
        for token in tokens:
            owner,revision,state,raw = coverage.db.execute(
                'SELECT owner,revision,state,scopes FROM wc_writers WHERE token=?',(token,)).fetchone()
            if any(not Path(path).is_relative_to(scope) for path in json.loads(raw)):
                raise CoverageChanged('uncovered legacy writer overlaps history; scope remains invalid')
            if state=='active':
                captured.append(Registration(owner,token,revision))
    for registration in captured:
        # Exact owner/token/revision protects the measurement-to-close interval.
        coverage.closed(registration,closure_ref=digest(canonical(binding)))


def worker_setup(request, attempt, worker_fd, *, role):
    @contextmanager
    def install(ledger):
        with ExitStack() as stack:
            entry = getattr(ledger, 'inventory_entry', None)
            qualifier = entry.qualifier if entry is not None else InstalledQualifier(ledger,request,attempt,worker_fd,role=role)
            if entry is None:
                stack.callback(qualifier.close_readers)
            # Same lock order as sampling: execution ledger, then coverage DB.
            with ledger.serialized():
                entry = getattr(ledger, 'inventory_entry', None)
                coverage = entry.coverage if entry is not None else stack.enter_context(closing(WriterCoverage(
                    ledger.repository,request['backend']['control'],ledger.lease,
                    outputs=(Path(attempt).parent.parent,),resources=ledger.resources,
                    observer=ledger,check=ledger.check)))
                retirement = RecurringRetirement(ledger,coverage,qualifier)
                qualifier.retirement = retirement
                ledger.recurring_retirement = retirement
                members = MemberAccounting(ledger,qualifier)
            # Revalidate each retained certificate at process entry. This is a
            # bounded root list, never a payload/history census during samples.
            for scope in qualifier.history:
                binding = qualifier.closed_scope(Path(scope),ledger.lease)
                entry = getattr(ledger, 'inventory_entry', None)
                if entry is not None and entry.enabled:
                    entry.certify_history(scope,binding)
                    continue
                close_history_writers(coverage,scope,binding,qualifier)
                row = ledger.db.execute('SELECT phase FROM recurring_adoption WHERE scope=?',(scope,)).fetchone()
                if row is None:
                    retirement.start(scope)
                while not retirement.step(scope):
                    ledger.check()
            # Install before actual Repository/Checkpoints/PayloadScratch entry.
            stack.enter_context(route_coverage(coverage))
            ledger.installed_accounting = qualifier
            if role == 'capture':
                # Only the replacement capture writer may recover old member
                # intent. The supervisor installs a read/sampling adapter only.
                with ledger.serialized():
                    rows = ledger.db.execute('SELECT scope,binding,state FROM member_roots LIMIT 257').fetchall()
                if len(rows)>256:
                    raise CoverageChanged('capture reentry root bound exceeded')
                for scope,binding,state in rows:
                    with ledger.serialized():
                        effects = ledger.db.execute('SELECT token FROM member_effects WHERE scope=? LIMIT 257',(scope,)).fetchall()
                    if len(effects)>256:
                        raise CoverageChanged('capture reentry intent bound exceeded')
                    for (effect,) in effects:
                        members.recover(effect)
                    if state == 'closing':
                        qualifier._recovered(json.loads(binding))
                        qualifier.live.add(scope)
                        while not members.close_step(scope):
                            ledger.check()
            ledger.startup_check(request['limits'].get('max_volume_growth_bytes'))
            yield qualifier
    return install


@contextmanager
def legacy_setup(ledger):
    with closing(WriterCoverage(ledger.repository,
            next(Path(root) for root,domain in ledger.roots.items()
                 if domain=='control' and Path(root) not in ledger.volatile_roots),
            ledger.lease,outputs=ledger.volatile_roots,resources=ledger.resources,
            observer=ledger,check=ledger.check)) as coverage:
        for root in coverage.roots:
            coverage.invalidate(root,key='unmediated-worker:'+str(root),
                reason='legacy worker entry; no installed source/lifecycle qualification')
        yield


def worker_options(request, attempt, worker_fd, *, role, managed):
    # Managed operation has no dormant opt-in: absence of its independent
    # qualification refuses before first sample/Repository construction.
    setup = worker_setup(request,attempt,worker_fd,role=role) if managed else legacy_setup
    options = dict(installed_setup=setup)
    if managed:
        from .inventory_entry import setup as inventory_setup
        options['inventory_setup'] = inventory_setup(request,attempt,worker_fd,role)
    return options
