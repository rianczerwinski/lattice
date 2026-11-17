"""Recovery role over admitted shared reads and existing owned catalog writes.

No repository mutation lease, writer-credit retirement, or lifecycle settlement
is introduced here. Existing SharedCatalog and native Completion own those facts.
"""
from contextlib import contextmanager
import os
from pathlib import Path
import re

from .allocation_retirement import route_coverage
from .production_writer_boundary import admission, _document, _identity
from .restore_custody import inherited, validate_paths


class RecoveryCoverage:
    def __init__(self, catalog, monitor, request_reference, *, action, authority, provider_scopes=()):
        if action not in ('native-restore', 'native-verify', 'native-continue'):
            raise OSError('unsupported recovery role')
        self.catalog, self.monitor, self.action = catalog, monitor, action
        plan_ref, plan = _document(authority['plan']['ref'])
        admission_ref, resource_admission = _document(authority['admission']['ref'])
        if plan_ref != authority['plan'] or admission_ref != authority['admission']:
            raise OSError('recovery resource authority changed')
        if (resource_admission['plan_sha256'] != plan_ref['sha256']
                or resource_admission['unit'] != action or plan['action'] != action
                or plan['request'] != dict(path=request_reference['ref'],sha256=request_reference['sha256'])
                or resource_admission['shared_catalog'] != catalog.spec()
                or catalog.execution != admission_ref['ref']
                or plan.get('provider_scopes',[]) != list(map(str,provider_scopes))
                or monitor.job.max_spool_bytes != resource_admission['monitored_ceiling']):
            raise OSError('recovery plan/catalog/resource admission differs')
        from .installed_accounting import SOURCES
        from . import __file__ as package_file
        package = Path(package_file).resolve().parent
        for name in SOURCES:
            expected = plan['package'].get('lattice.'+name)
            import hashlib
            path = package/(name+'.py')
            if expected != dict(path=str(path),sha256=hashlib.sha256(path.read_bytes()).hexdigest()):
                raise OSError('recovery plan source closure differs: '+name)
        self.authority = authority
        self.request_reference, request = _document(request_reference['ref'])
        if self.request_reference != request_reference:
            raise OSError('recovery request changed')
        config_ref, config = _document(request['operator_config']['path'])
        if config_ref['sha256'] != request['operator_config']['sha256']:
            raise OSError('recovery configuration changed')
        self.config_reference, self.config = config_ref, config
        self.admitted = admission(config)
        if self.admitted is None:
            raise OSError('protected recovery requires existing independent admission')
        if request['source_root'] != config['source']:
            raise OSError('recovery source differs from admitted configuration')
        if not re.fullmatch(r'restic:[0-9a-f]{64}', request['recovery_reference']):
            raise OSError('exact recovery root required')
        self.repository = self.admitted['roots']['repository']
        self.kit = self.admitted['roots']['kit']
        self.control = self.admitted['roots']['control']
        kit_ref, kit = _document(self.kit/'recovery.json')
        if (request['kit_manifest'] != dict(path=kit_ref['ref'], sha256=kit_ref['sha256'])
                or kit['repository_id'] != request['repository_id']):
            raise OSError('recovery kit/repository identity differs')
        self.repository_id = request['repository_id']
        self.outputs = tuple(Path(request[k]) for k in ('raw_root', 'restored_root', 'evidence_root'))
        raw = self.outputs[0]
        self.operation = raw.with_name('.'+raw.name+'.repository-restore')
        self.provider_scopes = tuple(map(Path, provider_scopes))
        if self.provider_scopes and action != 'native-continue':
            raise OSError('provider scopes outside explicit continuation')
        self.write_roots = (self.control, *self.outputs, self.operation, *self.provider_scopes, catalog.root/'restore-temp')
        locks = self.repository/'locks'
        expected_locks = () if locks.is_relative_to(catalog.root) else (locks,)
        if tuple(catalog.lock_roots) != expected_locks:
            raise OSError('recovery catalog lock domain differs')
        # Every allocating domain, including native locks, must already lie in
        # the existing catalog's observed ownership. No external-root exemption.
        for path in (*self.write_roots, self.repository/'locks'):
            validate_paths((path,))
            catalog.domain(path)
        shared = (self.repository, self.kit)
        private = (*self.outputs, self.operation, *self.provider_scopes)
        if any(a == b or a.is_relative_to(b) or b.is_relative_to(a)
               for a in private for b in (*shared, self.control, Path(config['source']))):
            raise OSError('recovery output overlaps shared/source custody')
        if any(a == b or a.is_relative_to(b) or b.is_relative_to(a)
               for i,a in enumerate(private) for b in private[i+1:]):
            raise OSError('recovery output domains overlap')
        self.anchors = {p: _identity(p) for p in (self.repository, self.kit, self.control, catalog.root)}
        self.custody = inherited(required=True)
        self.check()

    def check(self):
        if self.monitor.inventory is not self.catalog:
            raise OSError('recovery monitor/catalog differs')
        if inherited(required=True) != self.custody:
            raise OSError('recovery custody changed')
        if self.custody['fd'] not in self.monitor.ownership_fds:
            raise OSError('recovery monitor lacks live custody')
        self.catalog.lease.validate(self.catalog.repository)
        self.monitor.check()
        for path, identity in self.anchors.items():
            if _identity(path) != identity:
                raise OSError('recovery domain identity changed')

    def validate_effect(self, scopes, route):
        self.check()
        paths = tuple(map(Path, scopes))
        if route == 'repository.entry':
            if paths != (self.repository, self.kit, self.control):
                raise OSError('recovery repository entry domain differs')
            return
        for path in paths:
            if not path.is_absolute() or path.resolve() != path or not any(path.is_relative_to(p) for p in self.write_roots):
                raise OSError('recovery write outside admitted output/control')
            self.catalog.domain(path)

    def begin(self, owner, token, scopes, *, route):
        self.validate_effect(scopes, route)
        # The existing durable native watches remain active until independent
        # parent reconciliation; returning never confers closure/retirement.
        for path in map(Path, scopes):
            if route == 'repository.native-command':
                self.catalog.watch(path, tree=True)
            elif route in ('repository.readback', 'repository.verifier-workspace', 'recovery.temporary'):
                self.catalog.watch(path, tree=True)
            elif route in ('repository.atomic', 'repository.atomic-temporary', 'sqlite.family-open'):
                self.catalog.admit_cohort([path])
            else:
                self.catalog.register(path)
        return token

    def native_command(self, repository, arguments):
        self.validate_effect((repository.path, repository.kit, repository.control), 'repository.entry')
        if repository.repository_id != self.repository_id or self.custody['fd'] not in repository.inherited_fds:
            raise OSError('recovery native identity/custody differs')
        args = list(arguments)
        allowed = args == ['cat', 'config']
        allowed |= len(args) == 4 and args[:3] == ['snapshots', '--json', '--tag'] and args[3].startswith('lattice-')
        allowed |= (len(args) == 3 and args[0] == 'dump' and re.fullmatch(r'[0-9a-f]{64}', args[1]) is not None
                    and args[2].startswith('/') and '..' not in Path(args[2]).parts)
        if len(args) == 6 and args[0] == 'restore' and args[2] == '--target' and args[4:] == ['--verify', '--quiet']:
            target = Path(args[3])
            allowed |= (re.fullmatch(r'[0-9a-f]{64}', args[1]) is not None and target.parent == self.control
                        and re.fullmatch(r'readback-[0-9a-f]{32}', target.name) is not None)
        if not allowed:
            raise OSError('native mutation outside qualified recovery read role')

    def spec(self):
        return dict(request_reference=self.request_reference, action=self.action, authority=self.authority,
                    provider_scopes=list(map(str,self.provider_scopes)))


@contextmanager
def recovery_scope(catalog, monitor, **spec):
    coverage = RecoveryCoverage(catalog, monitor, **spec)
    with route_coverage(coverage):
        yield coverage


def temporary_directory(*, prefix='', dir=None):
    """Preserve standard temporary semantics outside the protected recovery role."""
    import tempfile
    import uuid
    from contextlib import nullcontext
    from .allocation_retirement import _ACTIVE, before_effect
    coverage = _ACTIVE.get()
    if not isinstance(coverage, RecoveryCoverage):
        return tempfile.TemporaryDirectory(prefix=prefix, dir=dir)
    # Recovery verifier spools live in their admitted control, never ambient /tmp.
    parent = coverage.control if dir is None else Path(dir)
    path = parent/(prefix+uuid.uuid4().hex)
    before_effect((path,), 'recovery.temporary')
    path.mkdir(mode=0o700)
    # Retain these bounded spools for diagnosis, with no disposal/closure credit.
    class Retained:
        name = str(path)
        def __enter__(self):return self.name
        def __exit__(self, *exc):return False
        def cleanup(self):pass
    return Retained()
