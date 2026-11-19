import { describe, expect, it } from 'vitest';
import { controlIntent, controlStateObserved, groupState, parseInquiryGroups, validControl, type InquiryGroup } from './inquiryGroups';

const group: InquiryGroup = {
  group_id: 'group_fixture', state: 'active', revision: 41,
  operator_conversation_id: 'conversation_lieutenant', stop_acknowledged: false,
  stop_error: null, report: null, working_checkpoint: null,
  request: { assignment: 'Compare the proposed mechanisms.', owning_task_ref: 'task:fixture', operator_route: { model: 'gpt-6.1-sol' } },
  members: [{ key: 'opus', state: 'active', phase: 'respondent_running', inquiry_id: 'inquiry_opus',
    respondent_conversation_id: 'conversation_opus', operator_conversation_id: 'conversation_asker', report: null, working_checkpoint: null }],
};

describe('inquiry supervision', () => {
  it('distinguishes a retained stop request from confirmed stopped conversations', () => {
    expect(groupState({ ...group, state: 'stopped' })).toBe('Stopping conversations');
    expect(groupState({ ...group, state: 'stopped', stop_acknowledged: true })).toBe('Stopped');
  });

  it('reuses exact control bytes after a lost acknowledgement despite newer reads', () => {
    const first = controlIntent(undefined, group, 'pause', () => 'stable-operation');
    const resumed = controlIntent(JSON.parse(JSON.stringify(first)), { ...group, revision: 99 }, 'pause', () => 'must-not-be-used');
    expect(resumed).toEqual({ action: 'pause', expected_event_cursor: 41, idempotency_key: 'stable-operation' });
    expect(controlIntent(first, { ...group, revision: 99 }, 'stop', () => 'new-stop-operation'))
      .toEqual({ action: 'stop', expected_event_cursor: 99, idempotency_key: 'new-stop-operation' });
  });

  it('can observe accepted intent without claiming provider cancellation is finished', () => {
    const stop = controlIntent(undefined, group, 'stop', () => 'stable-stop');
    expect(controlStateObserved(group, stop)).toBe(false);
    expect(controlStateObserved({ ...group, state: 'stopped' }, stop)).toBe(true);
    expect(groupState({ ...group, state: 'stopped' })).not.toBe('Stopped');
  });

  it('retains valid persisted requests and refuses malformed control state', () => {
    expect(validControl({ action: 'pause', expected_event_cursor: 41, idempotency_key: 'retained-key' })).toBe(true);
    for (const value of [null, [], { action: 'launch', expected_event_cursor: 41, idempotency_key: 'retained-key' },
      { action: 'pause', expected_event_cursor: -1, idempotency_key: 'retained-key' }]) expect(validControl(value)).toBe(false);
  });

  it('keeps valid empty results distinct from malformed or unwired supervision', () => {
    expect(parseInquiryGroups({ items: [] })).toEqual([]);
    expect(parseInquiryGroups({ items: [group] })).toEqual([group]);
    for (const value of [{}, { items: null }, { items: [{ ...group, revision: null }] },
      { items: [{ ...group, state: 'stopped', stop_acknowledged: 'false' }] },
      { items: [{ ...group, members: [null] }] }, { items: [{ ...group, members: [{ key: 'missing-conversation' }] }] },
      { items: [{ ...group, available_children: null }] }, { items: [{ ...group, available_children: [{ key: 'missing-title' }] }] }]) {
      expect(() => parseInquiryGroups(value)).toThrow('valid supervision list');
    }
  });
});
