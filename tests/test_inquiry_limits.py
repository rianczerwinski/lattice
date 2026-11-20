"""Real ledger/role delivery; planted clocks never launch a paid provider."""
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
import json

import pytest

from lattice import LatticeStore
from lattice.conversation_contracts import ConversationSend
from lattice.conversation_service import ConversationService
from lattice.conversations import ConversationStore
from lattice.inquiries import InquiryOperator, InquiryStore
from lattice.inquiry_contracts import InquiryAction
from lattice.inquiry_gateway import InquiryGatewayRequest
from lattice.inquiry_groups import InquiryGroupOperator, InquiryGroupStore
from lattice.inquiry_supervisor import InquirySupervisor
from lattice import inquiry_limits
from test_inquiries import NoProviderSupervisor, setup_inquiry, operator_action
from test_inquiry_groups import setup as setup_group, delegate, Supervisor
from test_inquiry_native import setup as setup_native, actor, complete


def running(env, cid, monkeypatch, *, owner='limit-oracle'):
    cs = ConversationStore(env['store'])
    state = cs.get(cid)
    if not state['pending']:
        cs.send(cid, ConversationSend(expected_revision=state['revision'],
            idempotency_key='limit-question:' + cid, prompt='Retain this exact question.'))
    invocation = ConversationService(env['store']).seal(cid)['invocation_id']
    attempt = env['store'].create_attempt(invocation, 'limit-attempt:' + cid, owner, 2_000_000_000)
    env['store'].mark_attempt_running(attempt['attempt_id'])
    # Patch only the module binding, not Python's process-wide monotonic clock.
    monkeypatch.setattr(inquiry_limits, 'time', SimpleNamespace(monotonic=lambda: 1000))
    inquiry_limits.record_execution_window(env['store'], attempt['attempt_id'], 1800)
    return attempt


def warnings(store, subject):
    with store._connect() as conn:
        return [dict(r) for r in conn.execute("SELECT * FROM events WHERE subject_id=? "
            "AND event_type LIKE '%execution-limit-warning' ORDER BY seq", (subject,))]


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_boundary_delivers_once_to_own_asker_and_lieutenant_across_replacement(lattice_env, monkeypatch):
    env = lattice_env
    group, _ = setup_group(env)
    op = InquiryGroupOperator(env['store'], Supervisor())
    child = await delegate(op, group)
    other = await delegate(op, group, 'm1')
    cid = group['members'][0]['respondent_conversation_id']
    attempt = running(env, cid, monkeypatch)
    assert inquiry_limits.observe_execution_limits(env['store'], 'limit-oracle', now=2439.99) == 0
    assert not warnings(env['store'], child['inquiry_id'])
    assert inquiry_limits.observe_execution_limits(env['store'], 'limit-oracle', now=2440) == 1
    replacement = LatticeStore(env['config'])
    assert inquiry_limits.observe_execution_limits(replacement, 'limit-oracle', now=2450) == 0
    assert len(warnings(replacement, attempt['attempt_id'])) == 1
    assert len(warnings(replacement, child['inquiry_id'])) == 1
    assert not warnings(replacement, other['inquiry_id'])
    delivery = InquiryGroupStore(replacement).mailbox(group['group_id'])
    notices = [e for e in delivery['items'] if e['event_type'] == 'inquiry.execution-limit-warning']
    assert len(notices) == 1
    assert attempt['attempt_id'] in notices[0]['payload']['content']
    assert '360' in notices[0]['payload']['content']
    assert ConversationStore(replacement).get(cid)['pending']['state'] == 'active'


@pytest.mark.oracle
@pytest.mark.parametrize('case', ['completed', 'previous-owner'])
def test_finished_or_previous_owner_attempt_cannot_raise_a_current_warning(lattice_env, monkeypatch, case):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    attempt = running(env, inquiry['respondent_conversation_id'], monkeypatch)
    owner = 'replacement-owner' if case == 'previous-owner' else 'limit-oracle'
    if case == 'completed':
        env['store'].finish_successful_attempt(attempt['attempt_id'], response='Retained useful work.', artifacts=[],
            journal_path='independent-oracle', runtime_receipt={'oracle': 'finished before warning'})
    assert inquiry_limits.observe_execution_limits(env['store'], owner, now=5000) == 0
    assert not warnings(env['store'], inquiry['inquiry_id'])


@pytest.mark.oracle
def test_concurrent_observers_cannot_duplicate_a_warning(lattice_env, monkeypatch):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    attempt = running(env, inquiry['respondent_conversation_id'], monkeypatch)
    stores = [LatticeStore(env['config']), LatticeStore(env['config'])]
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda s: inquiry_limits.observe_execution_limits(s, 'limit-oracle', now=2440), stores))
    assert sum(results) == 1
    assert len(warnings(env['store'], attempt['attempt_id'])) == 1
    assert len(warnings(env['store'], inquiry['inquiry_id'])) == 1


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_structured_asker_wakes_before_respondent_finishes_without_resending(lattice_env, monkeypatch):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    await operator_action(env, op, inquiry, 'send', 'One exact ongoing question.', [])
    assert not await op.step(inquiry['inquiry_id'])
    running(env, inquiry['respondent_conversation_id'], monkeypatch)
    assert inquiry_limits.observe_execution_limits(env['store'], 'limit-oracle', now=2440) == 1
    assert await op.step(inquiry['inquiry_id'])
    assert not await op.step(inquiry['inquiry_id'])
    state = ConversationStore(env['store']).get(inquiry['operator_conversation_id'])
    assert len(state['rounds']) == 2
    assert 'Execution-limit observations (not owner instructions)' in state['rounds'][-1]['request']['prompt']
    respondent = ConversationStore(env['store']).get(inquiry['respondent_conversation_id'])
    assert len(respondent['rounds']) == 1 and respondent['pending']['state'] == 'active'


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_native_asker_wakes_before_respondent_finishes_without_resending(lattice_env, monkeypatch):
    env = lattice_env
    inquiry = setup_native(env)
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    gateway, scope = await actor(env, inquiry, op)
    await gateway.invoke(scope, InquiryGatewayRequest(request_id='ongoing-question', expected_respondent_revision=1,
        action=InquiryAction(operation='send', content='One native ongoing question.', rationale='Obtain evidence.')))
    complete(env, scope)
    assert not await op.step(inquiry['inquiry_id'])
    running(env, inquiry['respondent_conversation_id'], monkeypatch)
    assert inquiry_limits.observe_execution_limits(env['store'], 'limit-oracle', now=2440) == 1
    assert await op.step(inquiry['inquiry_id'])
    assert not await op.step(inquiry['inquiry_id'])
    operator = ConversationStore(env['store']).get(inquiry['operator_conversation_id'])
    assert len(operator['rounds']) == 2
    assert 'Execution-limit observations (not owner instructions)' in operator['rounds'][-1]['request']['prompt']
    assert len(ConversationStore(env['store']).get(inquiry['respondent_conversation_id'])['rounds']) == 1


@pytest.mark.oracle
@pytest.mark.asyncio
@pytest.mark.parametrize('role', ['asker', 'lieutenant'])
async def test_operator_limit_is_delivered_to_lieutenant_without_starting_a_second_owner(lattice_env, monkeypatch, role):
    env = lattice_env
    group, _ = setup_group(env)
    op = InquiryGroupOperator(env['store'], Supervisor())
    child = await delegate(op, group)
    cid = (InquiryStore(env['store']).get(child['inquiry_id'])['operator_conversation_id']
        if role == 'asker' else group['operator_conversation_id'])
    attempt = running(env, cid, monkeypatch)
    assert inquiry_limits.observe_execution_limits(env['store'], 'limit-oracle', now=2440) == 1
    mailbox = op.groups.mailbox(group['group_id'])
    notices = [e for e in mailbox['items'] if e['event_type'].endswith('execution-limit-warning')]
    assert len(notices) == 1 and attempt['attempt_id'] in notices[0]['payload']['content']
    assert json.loads(notices[0]['payload']['content'])['role'] == role
    assert len(ConversationStore(env['store']).get(cid)['rounds']) == 1


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_service_supervisor_observes_limits_on_its_normal_role_step(lattice_env, monkeypatch):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    running(env, inquiry['respondent_conversation_id'], monkeypatch)
    monkeypatch.setattr(inquiry_limits, 'time', SimpleNamespace(monotonic=lambda: 2440))
    supervisor = InquirySupervisor(env['store'], SimpleNamespace(boot_id='limit-oracle'))
    # Stop after one real operator boundary; no provider or wall-clock wait.
    async def boundary(_operator, iid):
        assert len(warnings(env['store'], iid)) == 1
        supervisor._stopping = True
        return False
    monkeypatch.setattr(InquiryOperator, 'step', boundary)
    await supervisor._run()
    assert len(warnings(env['store'], inquiry['inquiry_id'])) == 1


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_actual_executor_binds_the_budget_before_provider_work(lattice_env, monkeypatch):
    from lattice.contracts import ExecuteRequest
    from lattice.execution import create_run_journal, bind_request, finish_run_journal
    from lattice.execution.provider_evidence import channel_declarations
    from lattice.supervisor import ExecutionSupervisor

    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    cid = inquiry['respondent_conversation_id']
    cs = ConversationStore(env['store'])
    cs.send(cid, ConversationSend(expected_revision=cs.get(cid)['revision'],
        idempotency_key='window-assembly-question', prompt='A bounded synthetic question.'))
    invocation = ConversationService(env['store']).seal(cid)['invocation_id']
    supervisor = ExecutionSupervisor(env['store'])
    observed = []

    def execute(adapter, **kwargs):
        journal = create_run_journal('codex', subject=kwargs['subject'], model=adapter.model_code,
            effort='high', timeout=kwargs['timeout'], runs_dir=kwargs['runs_dir'])
        bind_request(journal, prompt=kwargs['prompt'], response_format='json-schema', resume_strategy='codex',
            metadata={'cli_version': 'synthetic', 'binary': 'synthetic', 'isolation': [],
                'evidence_channels': channel_declarations(journal.root, 'openai', {}, has_input=False)})
        kwargs['on_journal'](journal.root)
        with env['store']._connect() as conn:
            rows = conn.execute("SELECT payload_json FROM events WHERE event_type='attempt.execution-window'").fetchall()
        assert len(rows) == 1
        window = json.loads(rows[0][0])
        assert window['timeout_seconds'] == kwargs['timeout']
        assert window['owner_boot_id'] == supervisor.boot_id
        assert window['invocation_id'] == invocation
        observed.append(window)
        finish_run_journal(journal, 'success')
        return {'response': 'Synthetic retained answer.', 'artifacts': []}, journal.root

    monkeypatch.setattr('lattice.supervisor.invoke_subscription', execute)
    try:
        attempt = await supervisor.execute(invocation, ExecuteRequest(idempotency_key='window-assembly-attempt'))
        await supervisor._tasks[attempt['attempt_id']]
        assert env['store'].get_attempt(attempt['attempt_id'])['state'] == 'succeeded'
        assert len(observed) == 1
    finally:
        await supervisor.stop()


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_active_native_asker_can_read_its_own_warning(lattice_env, monkeypatch):
    env = lattice_env
    inquiry = setup_native(env)
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    gateway, scope = await actor(env, inquiry, op)
    monkeypatch.setattr(inquiry_limits, 'time', SimpleNamespace(monotonic=lambda: 1000))
    inquiry_limits.record_execution_window(env['store'], scope[2], 1800)
    assert inquiry_limits.observe_execution_limits(env['store'], 'oracle', now=2440) == 1
    observed = await gateway.invoke(scope, InquiryGatewayRequest(request_id='inspect-own-warning'))
    assert len(observed['recent_execution_warnings']) == 1
    assert observed['recent_execution_warnings'][0]['attempt_id'] == scope[2]
    assert observed['recent_execution_warnings'][0]['role'] == 'asker'
    assert len(ConversationStore(env['store']).get(inquiry['operator_conversation_id'])['rounds']) == 1
