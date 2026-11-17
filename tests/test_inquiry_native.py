"""Native operator assembly, durable gateway actions and replacement behavior."""
import tomllib
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from lattice.contracts import AttemptState, ProviderRoute, execution_policy
from lattice.conversation_contracts import ConversationCreate
from lattice.conversation_service import ConversationService
from lattice.conversations import ConversationStore
from lattice.execution import adapters
from lattice.execution.providers.codex import InquiryTools, INQUIRY_CAPABILITY_ENV, INQUIRY_TOOLS, INQUIRY_DISABLED_FEATURES
from lattice.inquiries import InquiryOperator, InquiryStore
from lattice.inquiry_contracts import InquiryCreate, InquiryAction
from lattice.inquiry_contracts import InquiryControl
from lattice.inquiry_gateway import InquiryGateway, InquiryGatewayRequest
from lattice.security import OperatorSessions
from test_inquiries import NoProviderSupervisor, provider


def setup(env):
    cs = ConversationStore(env['store'])
    cid = cs.create(ConversationCreate(project_id=env['project']['project_id'],
        title='Native respondent', owning_task_ref='task:native-inquiry',
        route=env['route'], idempotency_key='native-respondent'))['conversation_id']
    return InquiryStore(env['store']).create(InquiryCreate(project_id=env['project']['project_id'],
        owning_task_ref='task:native-inquiry', assignment='Obtain a proposal, challenge it and report.',
        authorization='Scoped synthetic consultation only; no external actions.',
        respondent_conversation_id=cid, idempotency_key='native-inquiry'))


async def actor(env, inquiry, op):
    assert await op.step(inquiry['inquiry_id'])
    assert not await op.step(inquiry['inquiry_id'])
    cid = inquiry['operator_conversation_id']
    invocation = ConversationService(env['store']).seal(cid)['invocation_id']
    attempt = env['store'].create_attempt(invocation, 'native-actor:' + invocation, 'oracle', 2_000_000_000)
    env['store'].mark_attempt_running(attempt['attempt_id'])
    gateway = InquiryGateway(env['store'], NoProviderSupervisor())
    return gateway, gateway.scope_for_attempt(attempt['attempt_id'])


def complete(env, scope, prose='Plain prose, not JSON. {arbitrary: punctuation}'):
    env['store'].finish_successful_attempt(scope[2], response=prose, artifacts=[],
        journal_path='oracle', runtime_receipt={'oracle': 'actual gateway actions were recorded separately'})


@pytest.mark.contract
def test_native_profile_compiles_exact_tools_without_credential_or_ambient_authority(tmp_path):
    route = InquiryCreate.model_fields['operator_route'].default_factory()
    profile = adapters.route_adapter(route.model_dump())
    policy = adapters.validate_execution_policy(profile, **execution_policy(route.model_dump()))
    binding = InquiryTools('http://127.0.0.1:9010', 'secret-scoped-capability', 'inquiry_one', 'round_one', 'attempt_one')
    command, _, _ = adapters.build_command(profile, binary='codex', isolated=tmp_path,
        schema_path=tmp_path/'schema.json', output_path=tmp_path/'answer.txt', effort='high',
        prompt='Conduct the consultation.', effective_policy=policy, inquiry_tools=binding)
    table = tomllib.loads(next(a for a in command if a.startswith('mcp_servers=')))['mcp_servers']
    assert set(table) == {'lattice_inquiry'}
    declared = table['lattice_inquiry']
    assert declared['env_vars'] == [INQUIRY_CAPABILITY_ENV]
    assert declared['enabled_tools'] == list(INQUIRY_TOOLS)
    assert declared['required'] and declared['startup_readiness'] == 'connection'
    assert declared['default_tools_approval_mode'] == 'approve'
    assert declared['args'][:2] == ['-I', '-c']
    assert '--output-schema' not in command and '--ephemeral' in command
    assert 'web_search="disabled"' in command
    assert command[command.index('shell_tool')-1] == '--disable'
    assert command[command.index('unified_exec')-1] == '--disable'
    assert 'secret-scoped-capability' not in str(command) + repr(binding)
    assert 'mcp-disabled' not in policy['enforcement']
    for feature in INQUIRY_DISABLED_FEATURES:
        assert command[command.index(feature)-1] == '--disable'
    assert command[command.index('skip_host_skill_discovery')-1] == '--enable'
    assert command[command.index('code_mode_host')-1] == '--enable'
    with pytest.raises(adapters.SubscriptionRouteUnavailable, match='executor-bound'):
        adapters.build_command(profile, binary='codex', isolated=tmp_path,
            schema_path=tmp_path/'schema.json', output_path=tmp_path/'answer.txt', effort='high',
            prompt='No binding.', effective_policy=policy)
    with pytest.raises(adapters.SubscriptionRouteUnavailable, match='only conversation-operator'):
        adapters.invoke_subscription(adapters.DEFAULT_ADAPTERS[1], prompt='Forbidden binding.',
            schema={'type': 'object'}, runs_dir=tmp_path, subject='forbidden', inquiry_tools=binding)


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_native_actions_yield_then_wake_without_parsing_prose_or_repeating_question(lattice_env):
    env = lattice_env
    inquiry = setup(env)
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    gateway, scope = await actor(env, inquiry, op)
    sent = await gateway.invoke(scope, InquiryGatewayRequest(request_id='send-one', expected_respondent_revision=1,
        action=InquiryAction(operation='send', content='Give the violet proposal.', rationale='Obtain a proposal.')))
    complete(env, scope)
    assert not await op.step(inquiry['inquiry_id'])
    provider(env, inquiry['respondent_conversation_id'], 'Violet assumes amber.', [])
    assert await op.step(inquiry['inquiry_id'])
    assert not await op.step(inquiry['inquiry_id'])
    cid = inquiry['operator_conversation_id']
    sealed = ConversationService(env['store']).seal(cid)
    attempt = env['store'].create_attempt(sealed['invocation_id'], 'second-native-actor', 'oracle', 2_000_000_000)
    env['store'].mark_attempt_running(attempt['attempt_id'])
    scope = gateway.scope_for_attempt(attempt['attempt_id'])
    view = ConversationStore(env['store']).get(inquiry['respondent_conversation_id'])
    await gateway.invoke(scope, InquiryGatewayRequest(request_id='finish', expected_respondent_revision=view['revision'],
        action=InquiryAction(operation='finish', content='Violet depends on amber; evidence is retained.', rationale='Assignment result.')))
    complete(env, scope, 'A natural closing reply.')
    assert not await op.step(inquiry['inquiry_id'])
    result = InquiryStore(env['store']).get(inquiry['inquiry_id'])
    assert result['state'] == 'completed' and 'amber' in result['report']
    rounds = ConversationStore(env['store']).get(inquiry['respondent_conversation_id'])['rounds']
    assert [r['request']['prompt'] for r in rounds] == ['Give the violet proposal.']
    assert rounds[0]['round_id'] == sent['round_id']
    requests = [e['payload'] for e in InquiryStore(env['store']).events(inquiry['inquiry_id']) if e['event_type']=='inquiry.operator-request']
    assert len(requests) == 2 and all(r['request']['output_contract']['mode']=='markdown' for r in requests)


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_replacement_reconciles_admitted_gateway_action_before_operator_recovery(lattice_env):
    env = lattice_env
    inquiry = setup(env)
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    gateway, scope = await actor(env, inquiry, op)
    original = gateway.operator.inquiries.append

    def lost_ack(iid, kind, payload, key):
        if kind == 'action-result':
            raise RuntimeError('lost acknowledgment after send admission')
        return original(iid, kind, payload, key)

    gateway.operator.inquiries.append = lost_ack
    with pytest.raises(RuntimeError, match='lost acknowledgment'):
        await gateway.invoke(scope, InquiryGatewayRequest(request_id='send-one', expected_respondent_revision=1,
            action=InquiryAction(operation='send', content='One retained question.', rationale='test')))
    env['store'].finish_attempt(scope[2], state=AttemptState.failed, failure_kind='timeout', error_text='planted lost native process')
    replacement = InquiryOperator(env['store'], NoProviderSupervisor())
    assert await replacement.step(inquiry['inquiry_id'])  # Reconcile the original action key.
    assert not await replacement.step(inquiry['inquiry_id'])  # Wait for its admitted respondent.
    provider(env, inquiry['respondent_conversation_id'], 'One retained answer.', [])
    assert await replacement.step(inquiry['inquiry_id'])  # Continue the same failed asker round.
    respondent = ConversationStore(env['store']).get(inquiry['respondent_conversation_id'])
    operator = ConversationStore(env['store']).get(inquiry['operator_conversation_id'])
    assert len(respondent['rounds']) == 1 and respondent['rounds'][0]['state'] == 'completed'
    assert operator['pending']['round_id'] == scope[1]
    assert len(operator['rounds'][0]['executions']) == 2
    assert operator['rounds'][0]['executions'][0]['attempts'][0]['failure_kind'] == 'timeout'


@pytest.mark.regression
@pytest.mark.asyncio
async def test_native_tool_host_failure_is_visible_and_explicit_repair_resume_advances(lattice_env):
    env = lattice_env
    inquiry = setup(env)
    records = InquiryStore(env['store'])
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    _, scope = await actor(env, inquiry, op)
    complete(env, scope, 'The tool host returned code-mode host is disabled; no question was sent.')
    assert await op.step(inquiry['inquiry_id'])
    blocked = records.get(inquiry['inquiry_id'])
    assert blocked['state']=='needs_attention' and 'code-mode host is disabled' in blocked['report']
    assert not await op.step(inquiry['inquiry_id'])
    records.control(inquiry['inquiry_id'], InquiryControl(action='resume', idempotency_key='native-host-repaired'))
    assert await op.step(inquiry['inquiry_id'])
    assert not await op.step(inquiry['inquiry_id'])
    rounds = ConversationStore(env['store']).get(inquiry['operator_conversation_id'])['rounds']
    assert len(rounds)==2 and rounds[0]['state']=='completed'
    assert 'resumed_after_attention' in rounds[1]['request']['prompt']


@pytest.mark.contract
@pytest.mark.parametrize('changes', [dict(tools=['lattice_inquiry','shell']), dict(network_policy='provider_managed'), dict(permissions=['all'])])
def test_native_operator_rejects_widened_authority(changes):
    route = InquiryCreate.model_fields['operator_route'].default_factory().model_dump()
    route.update(changes)
    profile = adapters.route_adapter(route)
    with pytest.raises(adapters.SubscriptionRouteUnavailable):
        adapters.validate_execution_policy(profile, **execution_policy(route))


@pytest.mark.oracle
def test_operator_probe_requires_native_code_host_even_when_base_probe_passes():
    features = set(adapters.CODEX_DISABLED_FEATURES) | set(INQUIRY_DISABLED_FEATURES) | {'skip_host_skill_discovery'}
    replies = [SimpleNamespace(returncode=0, stdout='\n'.join(features), stderr=''),
        SimpleNamespace(returncode=0, stdout=' '.join(adapters.CODEX_REQUIRED_EXEC_OPTIONS), stderr='')]
    with patch('lattice.execution.adapters.subprocess.run', side_effect=replies):
        assert adapters._codex_capability_probe('/oracle/codex')[0]
    with patch('lattice.execution.adapters.subprocess.run', side_effect=replies):
        valid, reason = adapters._codex_capability_probe('/oracle/codex', inquiry_tools=True)
    assert not valid and 'code_mode_host' in reason


@pytest.mark.oracle
def test_base_qualification_cannot_authorize_a_different_operator_profile(tmp_path, monkeypatch):
    binary = tmp_path/'codex'
    binary.write_bytes(b'qualification identity only; never executed')
    monkeypatch.setattr(adapters.shutil, 'which', lambda _: str(binary))
    monkeypatch.setattr(adapters, '_RUNTIME_QUALIFICATION_CACHE', {})
    seen = []

    def status(profiles, **kwargs):
        profile = profiles[0]
        seen.append(profile.profile_id)
        allowed = 'conversation-operator' not in profile.qualified_profiles
        return [dict(qualified=True, operational=allowed, control_surface_qualified=allowed,
            control_surface_detail='operator controls missing' if not allowed else 'base available')]

    monkeypatch.setattr(adapters, 'installed_adapter_status', status)
    base = next(p for p in adapters.DEFAULT_ADAPTERS if p.provider_code=='openai')
    adapters.require_current_adapter_qualification(base)
    with pytest.raises(adapters.SubscriptionRouteUnavailable, match='operator controls missing'):
        adapters.require_current_adapter_qualification(adapters.conversation_operator_profile(base))
    assert len(seen)==2 and seen[0]!=seen[1]


@pytest.mark.oracle
@pytest.mark.asyncio
@pytest.mark.parametrize('fails', [False, True])
async def test_supervisor_mints_and_revokes_scope_on_actual_attempt(lattice_env, monkeypatch, fails):
    from lattice.supervisor import ExecutionSupervisor
    from lattice.contracts import ExecuteRequest
    from lattice.execution import create_run_journal, bind_request, finish_run_journal, SubscriptionInvocationFailed
    env = lattice_env
    inquiry = setup(env)
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    await op.step(inquiry['inquiry_id'])
    await op.step(inquiry['inquiry_id'])
    sealed = ConversationService(env['store']).seal(inquiry['operator_conversation_id'])
    supervisor = ExecutionSupervisor(env['store'])
    sessions = OperatorSessions()
    supervisor.inquiry_gateway = InquiryGateway(env['store'], supervisor)
    supervisor.operator_sessions = sessions
    observed = []

    def execute(adapter, **kwargs):
        tools = kwargs['inquiry_tools']
        scope = sessions.inquiry_scope(tools.capability)
        assert scope == (inquiry['inquiry_id'], tools.round_id, tools.attempt_id)
        supervisor.inquiry_gateway.validate_actor(scope)
        observed.append(tools.capability)
        journal = create_run_journal('codex', subject=kwargs['subject'], model=adapter.model_code,
            effort='high', timeout=10, runs_dir=kwargs['runs_dir'])
        bind_request(journal, prompt=kwargs['prompt'], response_format='native-text', resume_strategy='codex',
            metadata={'cli_version': 'oracle', 'binary': 'oracle', 'isolation': [], 'inquiry_scope': tools.public_scope()})
        finish_run_journal(journal, 'failed' if fails else 'success')
        if fails:
            raise SubscriptionInvocationFailed('timeout', 'planted native process loss', journal=journal.root)
        return {'content': 'An ordinary native reply.'}, journal.root

    monkeypatch.setattr('lattice.supervisor.invoke_subscription', execute)
    attempt = await supervisor.execute(sealed['invocation_id'], ExecuteRequest(idempotency_key='native-scope-oracle'))
    await supervisor._tasks[attempt['attempt_id']]
    assert len(observed)==1 and sessions.inquiry_scope(observed[0]) is None
    result = env['store'].get_attempt(attempt['attempt_id'])
    assert result['state'] == ('failed' if fails else 'succeeded'), result
    await supervisor.stop()
