"""Private entry composition over the reviewed shared catalog, never a second ledger."""
import threading
import time
from pathlib import Path
from .boundary20 import require, digest
from .accounting22 import supervisor_policy, valid_sample
from .shared23 import SharedCatalog


class InheritedOwnership:
    def __init__(self, root, item, inherited):
        self.root, self.item, self.inherited = Path(root), item, inherited

    def validate(self, repository):
        require(Path(repository) == self.root, 'assembly allocation root differs')
        require(self.inherited(required=True) == self.item, 'assembly inherited lease changed')


def seed_catalog(inventory, admission, lease, *, plan=None):
    if plan is not None and plan.get('action') == 'native-integrity':
        from lattice.production_writer_boundary import _document,admission as writer_admission
        ref, config = _document(plan['configuration']['ref'])
        require(ref == plan['configuration'], 'integrity configuration changed before seed')
        bound = writer_admission(config)
        require(bound is not None, 'integrity protected admission required')
        require(bound['roots']['repository'].is_relative_to(inventory.root) and
                bound['roots']['control'].is_relative_to(inventory.root),
                'integrity native mutation domains require existing full catalog ownership')
    if plan is not None and plan.get('action') in ('native-restore','native-verify','native-continue'):
        from lattice.production_writer_boundary import _document
        reference, request = _document(plan['request']['path'])
        require(reference['sha256'] == plan['request']['sha256'], 'recovery request changed before catalog seed')
        return seed_recovery_catalog(inventory, admission, lease, reference['ref'])
    # The existing admission is the sole census. A fresh catalog belongs to this
    # execution; restart/adoption of a running catalog remains unsupported.
    home = inventory.root/('catalog-'+Path(admission).stem)
    require(not home.exists(), 'fresh admission catalog required')
    return SharedCatalog(home, root=inventory.root, index=inventory.index,
                         execution=str(admission), lease=lease, baseline=inventory,
                         growth_budget=plan['allocation_budget']['growth_bytes'] if plan and plan.get('action')=='native-integrity' else None)


def attach_catalog(admission, admission_path, home, lease):
    spec = admission['shared_catalog']
    require(spec['root'] == str(home) and spec['index'] == str(Path(home)/'immutable-index.jsonl'),
            'admission shared allocation roots differ')
    require(spec['execution'] == str(admission_path), 'catalog admission execution differs')
    return SharedCatalog(**spec, lease=lease)


class ParentReconciliation:
    """Single separately scheduled traversal; final evidence starts after exit.

    Invalidated passes retry within the existing wall deadline. An unknown
    allocation or traversal error remains a refusal, never an empty result.
    Ordinary safety does not call next() or wait for this worker.
    """
    def __init__(self, catalog, deadline):
        self.catalog, self.deadline = catalog, deadline
        self.stop = threading.Event()
        self.wake = threading.Event()
        self.lock = threading.Lock()
        self.epoch = 0
        self.completed_epoch = None
        self.error = None
        self.status = dict(phase='not-started', passes=0, units=0)
        self.thread = threading.Thread(target=self._run, name='parent-completeness', daemon=True)

    def request_final(self):
        with self.lock:
            self.epoch += 1
            self.completed_epoch = None
        self.wake.set()

    def check(self):
        if self.error is not None: raise self.error

    def final_ready(self):
        self.check()
        with self.lock:
            epoch = self.epoch
            complete = self.completed_epoch == epoch and epoch > 0
        return complete and self.catalog.reconciled_generation == self.catalog.generation

    def _run(self):
        try:
            while not self.stop.is_set():
                require(time.monotonic() < self.deadline, 'parent reconciliation wall deadline')
                with self.lock:
                    epoch = self.epoch
                    retained = epoch > 0 and self.completed_epoch == epoch
                if retained and self.catalog.reconciled_generation == self.catalog.generation:
                    self.wake.wait(.1); self.wake.clear()
                    continue
                self.status.update(phase='reconcile', units=0)
                iterator = self.catalog.reconcile()
                try:
                    for _ in iterator:
                        if self.stop.is_set(): return
                        require(time.monotonic() < self.deadline, 'parent reconciliation wall deadline')
                        self.status['units'] += 1
                        if self.status['units'] % 128 == 0: self.stop.wait(.01)
                finally: iterator.close()
                self.status['passes'] += 1
                complete = self.catalog.reconciled_generation == self.catalog.generation
                with self.lock:
                    if complete and epoch == self.epoch and epoch > 0:
                        self.completed_epoch = epoch
                self.status['phase'] = 'reconciled' if complete else 'invalidated'
                self.wake.wait(.1 if self.epoch else 1)
                self.wake.clear()
        except Exception as error:
            self.error = error
            self.status.update(phase='refused', error=dict(type=type(error).__name__, message=str(error)))

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, kind, error, traceback):
        self.stop.set(); self.wake.set(); self.thread.join(timeout=2)
        if self.thread.is_alive():
            if error is not None: error.add_note('parent reconciliation worker did not finish')
            else: raise RuntimeError('parent reconciliation worker did not finish')


def parent_policy(catalog, trial, reconciliation):
    policy = supervisor_policy(catalog, trial)
    terminal = {}
    def sealed(args):
        require(digest(args.accounting) == terminal['sha256'], 'reaped worker accounting changed')
        return terminal['item']
    def sample(args, state, **kwargs):
        reconciliation.check()
        if kwargs['final']:
            require(bool(terminal), 'final worker accounting not sealed after reap')
            require(reconciliation.final_ready(), 'post-exit parent reconciliation required')
        if terminal:
            # Freshness applies to live writers. The guardian has now reaped the
            # worker; pin its last fresh ready observation while independent
            # completeness runs. Never refresh its measurement timestamp.
            item = sealed(args)
            value = policy(args, {k:v for k,v in state.items() if k != 'launched_at'}, **kwargs)
            value += item['anonymous_charged_bytes']
            catalog.enforce_growth(item['anonymous_charged_bytes'])
            require(value <= args.bytes, 'owned_storage_budget after worker reap')
            return value
        return policy(args, state, **kwargs)
    def fresh(args, state):
        reconciliation.check()
        if not terminal: return policy.enforce_fresh(args, state)
        sealed(args)
        observed = catalog.last
        from .accounting22 import FRESHNESS
        require(observed is not None and 0 <= time.monotonic()-observed['started_monotonic'] <= FRESHNESS,
                'independent parent safety observation stale or missing')
    def request_final(args):
        # Called only on the live owned guardian's importer-exit observation.
        # No persisted result is used to adopt a process or authorize signals.
        item = valid_sample(args.accounting, args.accounting_identity, time.monotonic())
        require(item.get('accounting_state') == 'ready', 'final worker accounting is not ready')
        terminal.update(item=item, sha256=digest(args.accounting))
        reconciliation.request_final()
    def verify_final(args):
        reconciliation.check()
        require(bool(terminal), 'final worker accounting not sealed after reap')
        sealed(args)
        require(reconciliation.final_ready(), 'post-exit parent reconciliation required')
    sample.verify_final = verify_final
    sample.enforce_fresh = fresh
    sample.request_final = request_final
    sample.final_ready = reconciliation.final_ready
    return sample


def seed_recovery_catalog(inventory, admission_path, lease, request_path):
    """Use the admitted configuration's exact native lock root, on the same volume."""
    from lattice.production_writer_boundary import _document, admission
    reference, request = _document(request_path)
    config_ref, config = _document(request['operator_config']['path'])
    require(config_ref['sha256'] == request['operator_config']['sha256'], 'recovery configuration changed')
    bound = admission(config)
    require(bound is not None and request['source_root'] == config['source'], 'admitted recovery source required')
    locks = bound['roots']['repository']/'locks'
    from lattice.restore_custody import validate_paths
    validate_paths((locks,))
    home = inventory.root/('catalog-'+Path(admission_path).stem)
    require(not home.exists(), 'fresh admission catalog required')
    return SharedCatalog(home, root=inventory.root, index=inventory.index,
        execution=str(admission_path), lease=lease, baseline=inventory,
        lock_roots=() if locks.is_relative_to(inventory.root) else (locks,))


def resource_admission(inventory, admission_path, lease, plan_path, body):
    """The existing producer's seed-before-seal boundary for every action."""
    from .common21 import save_new
    from lattice.production_writer_boundary import _document
    reference, plan = _document(plan_path)
    require(plan.get('action', body['unit']) == body['unit'], 'resource admission action differs')
    catalog = seed_catalog(inventory, admission_path, lease, plan=plan)
    try:
        catalog.admit_cohort([admission_path])
        require(digest(plan_path) == reference['sha256'], 'resource plan changed before sealing')
        save_new(admission_path, dict(body, **(dict(plan=reference) if body['unit']=='native-integrity' else {}), shared_catalog=catalog.spec(),
            plan_sha256=reference['sha256'], unit=body['unit']))
    except BaseException:
        catalog.close()
        raise
    return catalog
