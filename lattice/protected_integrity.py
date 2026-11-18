"""Integrity coverage over the existing admitted shared catalog and monitor."""
from contextlib import contextmanager
from pathlib import Path
import hashlib
import json
import os
import re
import shutil

from .allocation_retirement import route_coverage
from .production_writer_boundary import admission, _document, _identity
from .restore_custody import inherited


class IntegrityCoverage:
    def __init__(self, config, monitor, descriptors):
        self.monitor, self.catalog, self.config = monitor, monitor.inventory, config
        self.admitted = admission(config)
        if self.admitted is None:
            raise OSError('integrity requires protected domain admission')
        self.repository = self.admitted['roots']['repository']
        self.kit, self.control = (self.admitted['roots'][n] for n in ('kit', 'control'))
        receipt_ref, receipt = _document(self.catalog.execution)
        plan_ref, plan = _document(receipt['plan']['ref'])
        if receipt['plan'] != plan_ref or receipt['plan_sha256'] != plan_ref['sha256']:
            raise OSError('integrity plan changed')
        config_ref, actual = _document(plan['configuration']['ref'])
        if (actual != config or config_ref != plan['configuration']
                or plan['action'] != 'native-integrity' or receipt['unit'] != 'native-integrity'
                or receipt['shared_catalog'] != self.catalog.spec()
                or receipt['monitored_ceiling'] != monitor.job.max_spool_bytes
                or receipt.get('allocation_budget') != plan.get('allocation_budget')):
            raise OSError('integrity configuration/resource admission differs')
        package = Path(__file__).resolve().parent
        from .installed_accounting import SOURCES
        for name in {*SOURCES, 'backup_integrity', 'protected_integrity'}:
            path = package/(name+'.py')
            if plan['package'].get('lattice.'+name) != dict(path=str(path),sha256=hashlib.sha256(path.read_bytes()).hexdigest()):
                raise OSError('integrity source closure differs: '+name)
        self.repository_id = _document(self.kit/'recovery.json')[1]['repository_id']
        self.custody = inherited(required=True)
        budget=receipt.get('allocation_budget',{})
        retained=budget.get('retained_bytes');growth=budget.get('growth_bytes')
        reservation=json.loads(os.pread(self.custody['fd'],65536,0))
        if (type(retained) is not int or retained<0 or type(growth) is not int
                or growth!=config['integrity']['reservation_bytes']
                or receipt['monitored_ceiling']!=retained+growth
                or budget.get('reservation')!=reservation
                or reservation['plannedBytes']<growth):
            raise OSError('integrity retained/growth reservation admission differs')
        self.retained_bytes,self.growth_bytes=retained,growth
        if self.custody['fd'] not in descriptors:
            raise OSError('integrity caller lacks inherited custody')
        self.anchors = {p:_identity(p) for p in (self.repository,self.kit,self.control,self.catalog.root)}
        # Publication mutates native objects. All such roots must belong to the
        # actual observed allocation domain; recovery's locks-only exception
        # cannot turn into authority over repository data.
        for p in (self.control, self.repository):self.catalog.domain(p)
        self.check()
        self.catalog.admit_cohort([self.control/'repository.lock'],sqlite_paths=[self.control/'catalog.sqlite3',self.control/'payload-scratch.sqlite3'])

    def check(self, *, force=False):
        if inherited(required=True) != self.custody or self.custody['fd'] not in self.monitor.ownership_fds:
            raise OSError('integrity live custody differs')
        self.catalog.lease.validate(self.catalog.repository)
        self.monitor.check()
        self.catalog.enforce_growth()
        for path, identity in self.anchors.items():
            if _identity(path) != identity:raise OSError('integrity domain identity changed')
        from .snapshot_repository import RepositoryLimits
        from .snapshot_capture import CaptureLimits
        floor=max(RepositoryLimits(**self.config['backend'].get('limits',{})).min_free_bytes,
                  CaptureLimits(**self.config['capture_limits']).min_free_bytes)
        if shutil.disk_usage(self.control).free < floor:
            from .snapshot_index import SnapshotResourceRefusal
            raise SnapshotResourceRefusal('integrity operating reserve breached')

    @property
    def observation(self):
        return dict(basis='existing shared total-owned monitor; no disposal credit',
                    owned_bytes=self.monitor.charge,ceiling_bytes=self.monitor.job.max_spool_bytes,
                    retained_bytes=self.retained_bytes,growth_budget_bytes=self.growth_bytes,
                    positive_growth_bytes=self.catalog.positive_growth_bytes)

    def begin(self, owner, token, scopes, *, route):
        self.check()
        paths=tuple(map(Path,scopes))
        if route=='repository.entry':
            if paths!=(self.repository,self.kit,self.control):raise OSError('integrity repository domain differs')
            return token
        for p in paths:
            if not p.is_absolute() or p.resolve()!=p or not p.is_relative_to(self.control):
                raise OSError('integrity effect outside admitted control')
            relative=p.relative_to(self.control)
            first=relative.parts[0] if relative.parts else ''
            allowed=(first in ('repository.lock','catalog.sqlite3','catalog.sqlite3-journal','catalog.sqlite3-wal','catalog.sqlite3-shm','payload-scratch.sqlite3','payload-scratch.sqlite3-journal','payload-scratch.sqlite3-wal','payload-scratch.sqlite3-shm')
                     or re.fullmatch(r'(native|readback|integrity|verification)-[0-9a-f]{32}',first)
                     or re.fullmatch(r'admission-retirement\.json(?:\.[0-9a-f]{32}\.tmp)?',first)
                     or first.startswith(('scheduled-integrity','scrub-','batch-scrub')))
            if not allowed:raise OSError('integrity control slot outside supported operation')
            if route in ('repository.native-command','repository.readback','integrity.home','integrity.batch','repository.verifier-workspace'):
                self.catalog.watch(p,tree=True)
            else:
                try:self.catalog.register(p)
                except RuntimeError as error:
                    if 'writer not in committed cohort or native scope' not in str(error):raise
                    self.catalog.admit_cohort([p])
        return token

    def native_command(self, repository, arguments, *, cwd=None):
        self.begin('native','native',(repository.path,repository.kit,repository.control),route='repository.entry')
        args=list(arguments)
        if args and args[0]=='backup':
            stage=Path(cwd) if cwd else Path('/')
            if stage.parent.parent!=self.control or stage.name!='stage':raise OSError('integrity native stage differs')
            intent_ref,intent=_document(stage.parent/'intent.json')
            purpose=intent.get('purpose')
            if purpose not in ('scrub-intent','scrub','health') or intent['repository_id']!=repository.repository_id:
                raise OSError('integrity native publication purpose differs')
            from .canonical import canonical_bytes
            tag='lattice-unit:'+hashlib.sha256(canonical_bytes(intent)).hexdigest()
            expected=['backup','--json','--no-scan','--force','--parent','','--read-concurrency','1','--tag',tag,'--tag','lattice-purpose:'+purpose,'--files-from-raw',str(stage.parent/'files.raw')]
            if args!=expected:raise OSError('integrity native publication arguments differ')
            return
        from .protected_recovery import RecoveryCoverage
        # The read role's exact argv restrictions apply unchanged.
        RecoveryCoverage.native_command(self,repository,args)

    def validate_effect(self, scopes, route):
        return self.begin('read','read',scopes,route=route)


def active(config, descriptors):
    from .backup_allocation import current
    monitor=current()
    if monitor is None or not hasattr(monitor,'prepare_native'):
        raise OSError('protected integrity requires existing supervised shared monitor')
    return IntegrityCoverage(config,monitor,descriptors)


def scheduled(config_path, fd, storage):
    """Installed scheduled caller for the existing allocation-runtime worker."""
    from .allocation_runtime import integrity_entry23
    return integrity_entry23.scheduled(config_path,fd,storage)
