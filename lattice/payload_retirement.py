"""Automatic bounded opportunities over the existing disposable-payload catalog.

The service's existing restart lifecycle rediscovers work; the catalog owns all
progress and success authority. No capture, native command, or credential read
is needed. A unit releases repository ownership before its scheduling yield.
"""
from contextlib import closing
import asyncio
import logging
from pathlib import Path
import sqlite3
import sys
import time

from . import backup_worker as worker
from .canonical import strict_json_loads
from .payload_scratch import PayloadScratch
from .repository_operation import operation


log = logging.getLogger(__name__)
# Shorter than the existing ten-second foreground opportunity. Entry/path caps
# also bound fast filesystems; time remains cooperative, not a syscall timeout.
UNIT_SECONDS = 1
UNIT_ENTRIES = 4096
YIELD_SECONDS = 1
IDLE_SECONDS = 30
ERROR_SECONDS = 60


def installed_configuration(data_root, configuration=None):
    if configuration is not None:
        from .backup_operator import configuration as load
        _, operator = load(configuration)
        if Path(operator['source']).resolve() != Path(data_root).resolve():
            raise ValueError('retirement configuration source differs from service root')
        return operator
    from .scheduled_settings import resolve
    runtime = Path(sys.prefix).parent
    if not (runtime / 'scheduled-backup.json').exists() and not (runtime / 'runtime.json').exists():
        return None  # Ordinary development/unconfigured service.
    return resolve(data_root=data_root).operator


def advance(config, after=''):
    """One fair scope visit, under the same native operation lease as owners."""
    backend = config.get('backend', {})
    if backend.get('kind') != 'restic-online-v1':
        return {'state': 'disabled'}
    repository, control = Path(backend['repository']), Path(backend['control'])
    catalog = control / 'payload-scratch.sqlite3'
    try:
        with operation(repository) as lease:
            if catalog.is_symlink():
                raise OSError('redirected payload catalog')
            if not catalog.exists():
                return {'state': 'idle'}
            with closing(sqlite3.connect(catalog.as_uri() + '?mode=ro', uri=True)) as db:
                # Round robin includes acknowledgment-loss backup scopes. Failed
                # or awaiting-success scopes cannot starve another scope.
                row = db.execute('''SELECT id,binding FROM scopes WHERE
                    (authority IS NOT NULL OR id LIKE 'backup-%' OR id LIKE 'batch-%') AND
                    (EXISTS(SELECT 1 FROM roots WHERE scope=id AND ready=1 AND planned=0) OR
                     EXISTS(SELECT 1 FROM paths WHERE scope=id AND done=0))
                    ORDER BY CASE WHEN id>? THEN 0 ELSE 1 END,id LIMIT 1''', (after,)).fetchone()
            if row is None:
                result = {'state': 'idle', 'observed_epoch': time.time()}
                worker._atomic(control / 'scheduled-retirement.json', result)
                return result
            scope, raw = row
            home = None
            with closing(PayloadScratch(repository, control, scope, strict_json_loads(raw), lease)) as scratch:
                try:
                    verifier = strict_json_loads(raw).get('contract_version') == 'LatticeVerifierWorkspace/1.0'
                    if scope.startswith('backup-') and not verifier:
                        from .backup_repository import successful_receipt, payload_binding
                        home = worker.BackupWorker(Path(config['control_root'])).home(scope[7:])
                        request = worker._read(home / 'request.json')
                        if (Path(request['backend']['repository']).resolve() != repository.resolve()
                                or Path(request['backend']['control']).resolve() != control.resolve()
                                or payload_binding(request) != strict_json_loads(raw)):
                            raise OSError('retirement worker/catalog binding differs')
                        found = successful_receipt(request, home)
                        if found is not None:
                            scratch.authorize(found[0])
                        elif scratch.status()['state'] != 'awaiting-success':
                            raise OSError('authorized payload lost its durable worker receipt')
                    elif scope.startswith('batch-'):
                        from .backup_repository import bind
                        binding = strict_json_loads(raw)
                        # Operator settings omit derived identity. Resolve it under
                        # this lease without native probes or baseline selection.
                        configured = bind(backend, Path(config['source']),
                            operation_lease=lease, select_baseline=False)
                        if binding['repository_id'] != configured['repository_id']:
                            raise OSError('retirement admission repository differs')
                        receipt = control / ('batch-'+binding['unit']) / 'receipt.json'
                        if receipt.exists() or scratch.status()['state'] != 'awaiting-success':
                            scratch.authorize_admission()
                    progress = scratch.status()
                    if progress['state'] != 'awaiting-success':
                        progress = scratch.retire(max_seconds=UNIT_SECONDS,
                            max_plan_entries=UNIT_ENTRIES, max_paths=UNIT_ENTRIES)
                        scratch.db.execute('UPDATE failures SET detail=NULL WHERE scope=?', (scope,))
                        scratch.db.commit()
                        progress = scratch.status()
                except Exception as error:
                    scratch.db.execute('INSERT OR REPLACE INTO failures VALUES(?,?)',
                        (scope, type(error).__name__ + ': ' + str(error)))
                    scratch.db.commit()
                    progress = scratch.status()
                if home is not None:
                    worker._atomic(home / 'payload-retirement.json', progress)
            result = {'state': 'failed' if progress['error'] else 'pending',
                      'scope': scope, 'progress': progress, 'observed_epoch': time.time(),
                      'unit_seconds': UNIT_SECONDS, 'unit_entries': UNIT_ENTRIES}
            worker._atomic(control / 'scheduled-retirement.json', result)
            return result
    except BlockingIOError:
        return {'state': 'contended', 'observed_epoch': time.time()}


class RetirementLoop:
    """Service lifecycle adapter; publication owners track actual thread exit."""
    def __init__(self, data_root, owners, *, held=None, configuration=None):
        self.data_root, self.owners = data_root, owners
        self.configuration = configuration
        self.held = held
        self.status = {'state': 'starting'}
        self.task = None

    def start(self):
        self.task = asyncio.create_task(self.run())

    def _advance(self, config, after):
        # Register actual ownership before checking the service maintenance gate.
        # No service writer is held while the payload unit runs.
        if self.held is not None and self.held():
            return {'state': 'held'}
        return advance(config, after)

    async def stop(self):
        # Cancellation stops scheduling. Shielding leaves the current bounded
        # unit registered until it really settles; never release a live lease.
        if self.task is not None:
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass

    async def run(self):
        config, after = None, ''
        while True:
            try:
                if config is None:
                    config = await asyncio.to_thread(installed_configuration, self.data_root, self.configuration)
                if config is None:
                    self.status = {'state': 'disabled'}
                else:
                    loop = asyncio.get_running_loop()
                    work = self.owners.start('payload-retirement',
                        lambda: loop.run_in_executor(None, self._advance, config, after))
                    # Observe a late failure even if shutdown cancels our waiter.
                    def settled(done):
                        if not done.cancelled() and done.exception() is not None:
                            log.error('payload retirement unit failed: %s', done.exception())
                    work.add_done_callback(settled)
                    self.status = await asyncio.shield(work)
                    after = self.status.get('scope', after)
            except Exception as error:
                self.status = {'state': 'failed', 'error': type(error).__name__ + ': ' + str(error)}
                log.warning('payload retirement continuation: %s', self.status['error'])
            state = self.status['state']
            delay = ERROR_SECONDS if state == 'failed' else YIELD_SECONDS if state == 'pending' else IDLE_SECONDS
            self.status = {**self.status, 'next_opportunity_seconds': delay}
            await asyncio.sleep(delay)
