"""Bounded real conversation/API preparation; no provider or native execution."""
import asyncio
import threading
import time
from contextvars import ContextVar
from types import SimpleNamespace

import httpx
import pytest

from lattice.conversation_service import ConversationService
from lattice.conversation_contracts import ConversationContinue, ConversationSteer
from lattice.maintenance import Maintenance
from lattice.contracts import MaintenanceTransitionV1
from lattice.security import ensure_cli_token
from lattice.server import create_app
from lattice.store import LatticeConflict
from test_recoverable_conversations import create, admit


class Block:
    """An external timer releases even when the tested event loop is blocked."""
    def __init__(self):
        self.entered = threading.Event()
        self.release = threading.Event()
        self.expired = threading.Event()
        self.timer = threading.Timer(3, self.expire)

    def expire(self):
        self.expired.set()
        self.release.set()

    def __enter__(self):
        self.timer.start()
        return self

    def __exit__(self, *_args):
        self.release.set()
        self.timer.cancel()
        self.timer.join()

    def wrap(self, function):
        def run(*args, **kwargs):
            self.entered.set()
            assert self.release.wait(4), 'fixture release failed'
            return function(*args, **kwargs)
        return run


async def entered(block):
    assert await asyncio.to_thread(block.entered.wait, 1), 'preparation did not enter'


def request(preview):
    return ConversationContinue(expected_revision=preview['revision'],
        expected_preview_sha256=preview['preview_sha256'], idempotency_key='continue-resource16')


def maintenance_request(store, action, **changes):
    status = Maintenance(store).status()
    return MaintenanceTransitionV1.model_validate(dict(action=action, maintenance_id='resource16', owner='fixture',
        reason='bounded preparation drain', identity=status['identity'], expected_event_id=status['event_id'],
        deadline_epoch=int(time.time())+30, **changes))


@pytest.mark.asyncio
@pytest.mark.parametrize('route', ['preview', 'continue', 'queued'])
async def test_blocked_preparation_keeps_actual_health_responsive(lattice_env, monkeypatch, route, record_property):
    env=lattice_env; cs, identity=create(env); admit(env,cs,identity,1)
    preview=ConversationService(env['store']).preview(identity)
    app=create_app(env['config']); store=app.state.store; supervisor=app.state.supervisor
    loop_thread=threading.get_ident(); executions=[]
    async def execute(invocation_id, value):
        assert threading.get_ident()==loop_thread
        executions.append(invocation_id)
    monkeypatch.setattr(supervisor,'execute',execute)
    method='_history' if route=='preview' else 'seal'
    original=getattr(ConversationService,method)
    with Block() as block:
        monkeypatch.setattr(ConversationService,method,block.wrap(original))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://127.0.0.1:9010',
                headers={'Authorization':'Bearer '+ensure_cli_token(env['config'].operator_token)}) as client:
            if route=='queued':
                work=asyncio.create_task(supervisor._dispatch_queued_conversations())
            else:
                suffix='recovery-preview' if route=='preview' else 'continue'
                body={} if route=='preview' else request(preview).model_dump(mode='json')
                work=asyncio.create_task(client.post(f'/api/v1/conversations/{identity}/{suffix}',json=body))
            try:
                started=time.monotonic()
                await entered(block)
                health=await client.get('/api/health')
                elapsed=time.monotonic()-started
                record_property('health_while_blocked_seconds',elapsed)
                assert health.status_code==200
                assert not block.expired.is_set(), 'event loop stalled until external fixture release'
                assert elapsed < 1.5
                assert not work.done()
                assert 'conversation-preparation' in store.publication_owners.snapshot()
            finally:
                block.release.set()
                result=await work
            if route!='queued':
                assert result.status_code==200,result.text
    assert len(executions)==(0 if route=='preview' else 1)


@pytest.mark.asyncio
async def test_cancelled_preview_retains_slot_and_blocks_freeze_until_thread_finishes(lattice_env, monkeypatch):
    from lattice.conversation_preparation import PreparationBusy
    env=lattice_env; cs,identity=create(env); admit(env,cs,identity,1)
    store=env['store']; service=ConversationService(store)
    with Block() as block:
        monkeypatch.setattr(service,'_history',block.wrap(service._history))
        tasks=[asyncio.create_task(service.preview_async(identity)) for _ in range(2)]
        try:
            await entered(block)
            for task in tasks:task.cancel()
            await asyncio.sleep(.02)
            assert all(not task.done() for task in tasks)
            assert len(store.conversation_preparation.active)==2
            assert store.publication_owners.snapshot().count('conversation-preparation')==2
            with pytest.raises(PreparationBusy):
                await ConversationService(store).preview_async(identity)
            Maintenance(store).transition(maintenance_request(store,'drain'))
            with pytest.raises(LatticeConflict,match='drain blocked'):
                Maintenance(store).transition(maintenance_request(store,'freeze'),local_blockers=store.publication_owners.snapshot)
        finally:
            block.release.set()
            results=await asyncio.gather(*tasks,return_exceptions=True)
        assert all(isinstance(result,asyncio.CancelledError) for result in results)
    assert not store.conversation_preparation.active
    assert not store.publication_owners.snapshot()
    assert Maintenance(store).transition(maintenance_request(store,'freeze'),local_blockers=store.publication_owners.snapshot)['phase']=='frozen'


@pytest.mark.asyncio
async def test_public_overload_refuses_before_work_and_queued_dispatch_waits(lattice_env, monkeypatch):
    env=lattice_env;cs,identity=create(env);admit(env,cs,identity,1)
    app=create_app(env['config']);store=app.state.store;supervisor=app.state.supervisor
    preview=ConversationService(store).preview(identity)
    executed=[]
    async def execute(invocation_id,value):executed.append(invocation_id)
    monkeypatch.setattr(supervisor,'execute',execute)
    with Block() as block:
        tasks=[asyncio.create_task(store.conversation_preparation.run(block.wrap(lambda:None))) for _ in range(2)]
        queued=None
        try:
            await entered(block)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://127.0.0.1:9010',
                    headers={'Authorization':'Bearer '+ensure_cli_token(env['config'].operator_token)}) as client:
                for suffix,body in [('recovery-preview',{}),('continue',request(preview).model_dump(mode='json'))]:
                    response=await client.post(f'/api/v1/conversations/{identity}/{suffix}',json=body)
                    assert response.status_code==503,response.text
                    assert response.json()['detail']['code']=='conversation_preparation_busy'
                queued=asyncio.create_task(supervisor._dispatch_queued_conversations())
                await asyncio.sleep(.02)
                assert not queued.done() and not executed
                assert len(store.conversation_preparation.active)==2
                assert cs.get(identity)['rounds'][0]['state']=='queued'
        finally:
            block.release.set()
            await asyncio.gather(*tasks)
            if queued:await queued
    assert len(executed)==1
    assert supervisor.startup_recovery_status['conversations']['state']=='ready'


@pytest.mark.asyncio
async def test_cancelled_dispatch_finishes_seal_and_execution_admission_on_loop(lattice_env, monkeypatch):
    env=lattice_env;cs,identity=create(env);admit(env,cs,identity,1)
    thread=threading.get_ident();executed=[]
    async def execute(invocation_id,value):
        assert threading.get_ident()==thread
        executed.append(invocation_id)
    service=ConversationService(env['store'],SimpleNamespace(execute=execute))
    with Block() as block:
        monkeypatch.setattr(service,'seal',block.wrap(service.seal))
        task=asyncio.create_task(service.dispatch(identity))
        try:
            await entered(block)
            task.cancel();await asyncio.sleep(.02);task.cancel();await asyncio.sleep(.02)
            assert not task.done()
            assert 'conversation-preparation' in env['store'].publication_owners.snapshot()
        finally:
            block.release.set()
            with pytest.raises(asyncio.CancelledError):await task
    assert len(executed)==1
    assert cs.get(identity)['rounds'][0]['executions'][0]['invocation_id']==executed[0]
    assert not env['store'].publication_owners.snapshot()


@pytest.mark.asyncio
async def test_offloop_dispatch_keeps_revision_and_idempotency_checks(lattice_env, monkeypatch):
    env=lattice_env;cs,identity=create(env);admit(env,cs,identity,1)
    executed=[]
    async def execute(invocation_id,value):executed.append((invocation_id,value.idempotency_key))
    service=ConversationService(env['store'],SimpleNamespace(execute=execute))
    preview=await service.preview_async(identity); value=request(preview)
    with Block() as block:
        original=service.seal
        monkeypatch.setattr(service,'seal',block.wrap(original))
        task=asyncio.create_task(service.dispatch(identity,continuation=value))
        try:
            await entered(block)
            cs.steer(identity,ConversationSteer(expected_revision=preview['revision'],idempotency_key='steer-resource16',content='retained correction'))
        finally:block.release.set()
        with pytest.raises(LatticeConflict,match='preview changed'):await task
    assert not executed
    monkeypatch.setattr(service,'seal',original)
    value=request(await service.preview_async(identity))
    receipt=await service.dispatch(identity,continuation=value)
    assert await service.dispatch(identity,continuation=value)==receipt
    assert len(cs.get(identity)['rounds'][0]['executions'])==1
    assert executed[0]==executed[1]  # Existing execution idempotency key survives replay.


@pytest.mark.asyncio
async def test_preparation_failure_and_submission_failure_release_capacity(lattice_env, monkeypatch):
    pool=lattice_env['store'].conversation_preparation
    def fail():raise OSError('planted read failure')
    with pytest.raises(OSError,match='planted read failure'):await pool.run(fail)
    await asyncio.sleep(0)  # PublicationOwners releases through its completion callback.
    assert not pool.active and not pool.owners.snapshot()
    loop=asyncio.get_running_loop();original=loop.run_in_executor
    monkeypatch.setattr(loop,'run_in_executor',lambda *_args:fail())
    with pytest.raises(OSError,match='planted read failure'):await pool.run(lambda:None)
    assert not pool.active and not pool.owners.snapshot()
    monkeypatch.setattr(loop,'run_in_executor',original)
    context=ContextVar('preparation-test');context.set('bound-recovery-context')
    assert await pool.run(context.get)=='bound-recovery-context'


@pytest.mark.asyncio
async def test_offloop_native_preview_and_seal_recheck_actual_fixture_head(native, monkeypatch):
    import json
    env,service,identity,parent,path,row=native
    monkeypatch.setattr('lattice.native_recovery.qualification',lambda *args:{'fixture':'independent synthetic gate'})
    executed=[]
    async def execute(invocation_id,value):executed.append(invocation_id)
    service.supervisor=SimpleNamespace(execute=execute)
    preview=await service.preview_async(identity)
    assert preview['mode']=='native'
    original=path.read_text()
    path.write_text(original+json.dumps({**row,'uuid':'unexpected-head','parentUuid':'head-one'})+'\n')
    assert (await service.preview_async(identity))['mode']=='portable'
    with pytest.raises(LatticeConflict,match='preview changed'):
        await service.dispatch(identity,continuation=request(preview))
    assert not executed


@pytest.mark.asyncio
async def test_revision_race_after_preview_still_refuses_at_transaction(lattice_env, monkeypatch):
    env=lattice_env;cs,identity=create(env);admit(env,cs,identity,1)
    executed=[]
    async def execute(invocation_id,value):executed.append(invocation_id)
    service=ConversationService(env['store'],SimpleNamespace(execute=execute))
    value=request(await service.preview_async(identity))
    with Block() as block:
        monkeypatch.setattr(service.lattice,'create_invocation_batch',block.wrap(service.lattice.create_invocation_batch))
        task=asyncio.create_task(service.dispatch(identity,continuation=value))
        try:
            await entered(block)
            cs.steer(identity,ConversationSteer(expected_revision=value.expected_revision,idempotency_key='race-after-preview',content='Changed at the final transaction boundary'))
        finally:block.release.set()
        with pytest.raises(LatticeConflict,match='revision changed'):await task
    assert not executed
    assert not cs.get(identity)['rounds'][0]['executions']


@pytest.mark.asyncio
async def test_shutdown_waits_for_queued_preparation(lattice_env, monkeypatch):
    from lattice.supervisor import ExecutionSupervisor
    env=lattice_env;cs,identity=create(env);admit(env,cs,identity,1)
    supervisor=ExecutionSupervisor(env['store']);executed=[]
    async def execute(invocation_id,value):executed.append(invocation_id)
    monkeypatch.setattr(supervisor,'execute',execute)
    with Block() as block:
        monkeypatch.setattr(ConversationService,'seal',block.wrap(ConversationService.seal))
        supervisor.kick_conversations()
        await entered(block)
        stop=asyncio.create_task(supervisor.stop())
        try:
            await asyncio.sleep(.02)
            assert not stop.done()
            assert 'conversation-preparation' in env['store'].publication_owners.snapshot()
        finally:
            block.release.set()
            await stop
    assert len(executed)==1
    assert not env['store'].publication_owners.snapshot()


from test_native_conversation_recovery import native
