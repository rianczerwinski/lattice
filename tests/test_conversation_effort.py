"""Reasoning changes retain source authority and exact historical route bytes."""
import pytest

from lattice.contracts import AttemptState, ProviderRoute
from lattice.conversation_contracts import ConversationCreate, ConversationContinue, ConversationSend
from lattice.conversation_service import ConversationService
from lattice.conversations import ConversationStore
from lattice.store import LatticeConflict
from test_conversation_recovery import attempt


def failed_research(env, monkeypatch=None, *, web=True):
    route = ProviderRoute(provider='anthropic', harness='claude', model='claude-opus-5-5',
        effort='max', execution_profile='research-fresh' if web else 'compiled-fresh',
        tools=['WebSearch', 'WebFetch'] if web else [], network_policy='provider_managed' if web else 'disabled')
    cs = ConversationStore(env['store'])
    value = ConversationCreate(project_id=env['project']['project_id'], title='Research continuation',
        owning_task_ref='task:effort-recovery', route=route, idempotency_key='effort-conversation')
    if monkeypatch is None:
        cid = cs.create(value)['conversation_id']
    else:
        # The preceding writer omitted the newly additive transport field in
        # both its native route row and original create request.
        route_dump = ProviderRoute.model_dump
        create_dump = ConversationCreate.model_dump
        def old_route(self, *args, **kwargs):
            result = route_dump(self, *args, **kwargs)
            result.pop('response_transport', None)
            return result
        def old_create(self, *args, **kwargs):
            result = create_dump(self, *args, **kwargs)
            result['route'].pop('response_transport', None)
            return result
        with monkeypatch.context() as old_writer:
            old_writer.setattr(ProviderRoute, 'model_dump', old_route)
            old_writer.setattr(ConversationCreate, 'model_dump', old_create)
            cid = cs.create(value)['conversation_id']
    cs.send(cid, ConversationSend(expected_revision=1, idempotency_key='effort-pending-question',
        prompt='Return the retained bounded research result.'))
    service = ConversationService(env['store'])
    active = attempt(env, service.seal(cid))
    env['store'].finish_attempt(active['attempt_id'], state=AttemptState.failed, failure_kind='timeout')
    return cs, cid, service, route, active


def continuation(preview, route=None, confirmed=()):
    return ConversationContinue(expected_revision=preview['revision'],
        expected_preview_sha256=preview['preview_sha256'], idempotency_key='effort-continue',
        route=route, confirmed_reason_sha256s=list(confirmed))


@pytest.mark.regression
def test_effort_only_continuation_does_not_reauthorize_unchanged_web_tools(lattice_env):
    env = lattice_env
    cs, cid, service, route, active = failed_research(env)
    changed = route.model_copy(update={'effort': 'high'})
    preview = service.preview(cid, route=changed.model_dump(mode='json'))
    assert not preview['blockers'] and preview['route_changed']
    assert {r['code'] for r in preview['required_confirmations']} == {'route.operator-change'}
    confirmed = [r['reason_sha256'] for r in preview['required_confirmations']]
    result = service.seal(cid, continuation=continuation(preview, changed, confirmed))
    assert cs.get(cid)['route']['effort'] == 'high'
    assert env['store'].get_invocation(active['invocation_id'])['route']['effort'] == 'max'
    assert env['store'].get_invocation(result['invocation_id'])['route']['tools'] == ['WebSearch', 'WebFetch']


@pytest.mark.contract
def test_effort_and_tool_change_still_requires_actual_authority_confirmation(lattice_env):
    cs, cid, service, route, active = failed_research(lattice_env, web=False)
    changed = route.model_copy(update={'effort': 'high', 'execution_profile': 'research-fresh',
        'tools': ['WebSearch', 'WebFetch'], 'network_policy': 'provider_managed'})
    preview = service.preview(cid, route=changed.model_dump(mode='json'))
    assert any(r['code'] == 'authority.tools-expanded' for r in preview['required_confirmations'])
    only_route = [r['reason_sha256'] for r in preview['required_confirmations'] if r['code']=='route.operator-change']
    with pytest.raises(LatticeConflict, match='explicit context confirmation'):
        service.seal(cid, continuation=continuation(preview, changed, only_route))
    assert cs.get(cid)['route'] == route.model_dump(mode='json')


@pytest.mark.regression
def test_additive_transport_default_is_not_a_route_change_or_historical_rewrite(lattice_env, monkeypatch):
    cs, cid, service, route, active = failed_research(lattice_env, monkeypatch)
    with lattice_env['store']._connect() as conn:
        original = conn.execute('SELECT route_json FROM conversations WHERE conversation_id=?', (cid,)).fetchone()[0]
    assert 'response_transport' not in original
    preview = service.preview(cid)
    assert not preview['route_changed'] and not preview['required_confirmations']
    service.seal(cid, continuation=continuation(preview))
    with lattice_env['store']._connect() as conn:
        retained = conn.execute('SELECT route_json FROM conversations WHERE conversation_id=?', (cid,)).fetchone()[0]
    assert retained == original
