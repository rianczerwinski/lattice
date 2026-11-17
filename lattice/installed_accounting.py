"""Managed-worker accounting assembly under the existing closure authority.

The independent qualification is consumed, never minted here. Its allocation
extension binds the writer source closure and exact cooperative mutation domain.
Historical adoption is metadata work before the first sample; current capture
members use the already durable execution ledger. No reusable baseline is made.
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


# Exact relevant modules, rather than the whole package revision. Changes to an
# unrelated model catalog do not invalidate accounting qualification. The parent
# qualifies this declared closure, including native/late writers, independently.
SOURCES = frozenset(('installed_accounting', 'allocation_members',
    'allocation_retirement', 'allocation_coverage', 'backup_allocation',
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
    with ledger.observation(), ledger.serialized():
        if ledger.get('phase') != 'sealed':
            raise OSError('SQLite writer requires synchronized original baseline')
        ledger._flush()
        for path in paths:
            ledger.safe(path)
            domain = ledger.domain(path)
            try:
                info = path.lstat()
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
        if not isinstance(rows,list) or len(rows)>256:
            raise CoverageChanged('bounded closed-history qualification required')
        for item in rows:
            scope = str(Path(item['scope']))
            if scope in self.history or Path(scope).is_relative_to(self.home):
                raise CoverageChanged('duplicate/current history scope')
            self.history[scope] = item
        self._ownership(ledger.lease)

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
        item = self.history.get(str(scope))
        if item is None:
            raise CoverageChanged('unclassified legacy scope retains conservative scan')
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
        control = Path(old_request['backend']['control'])
        allowed.update(str(control/(prefix+old_request['job_id'])) for prefix in ('online-','checkpoint-'))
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
            qualifier = InstalledQualifier(ledger,request,attempt,worker_fd,role=role)
            # Same lock order as sampling: execution ledger, then coverage DB.
            with ledger.serialized():
                coverage = stack.enter_context(closing(WriterCoverage(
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
    return dict(installed_setup=setup)
