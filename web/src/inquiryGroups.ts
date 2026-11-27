export const controlActions = ['pause', 'resume', 'stop'] as const;
export type GroupControlAction = typeof controlActions[number];
export type GroupControlIntent = {
  action: GroupControlAction;
  idempotency_key: string;
  expected_event_cursor: number;
};
export type InquiryAttention = {
  responsible_operator: 'owner' | 'lieutenant';
  next_action: string;
};
export type InquiryGroup = {
  group_id: string;
  state: string;
  revision: number;
  operator_conversation_id: string | null;
  stop_acknowledged: boolean;
  stop_error: { error: string } | null;
  report: string | null;
  attention?: InquiryAttention | null;
  working_checkpoint: { content: string } | null;
  available_children?: Array<{ key: string; title: string }>;
  request: {
    assignment: string;
    owning_task_ref: string;
    operator_route: { model: string };
    children?: Array<{ key: string; title: string }>;
  };
  members: Array<{
    key: string;
    state: string;
    phase: string;
    inquiry_id: string | null;
    event_cursor?: number | null;
    respondent_conversation_id: string;
    operator_conversation_id: string | null;
    report: string | null;
    attention?: InquiryAttention | null;
    working_checkpoint: { content: string } | null;
  }>;
};

export function parseInquiryGroups(value: unknown): InquiryGroup[] {
  const record = (item: unknown): item is Record<string, unknown> => Boolean(item) && typeof item === 'object' && !Array.isArray(item);
  const text = (item: unknown) => item === undefined || item === null || typeof item === 'string';
  const checkpoint = (item: unknown) => item === undefined || item === null || (record(item) && typeof item.content === 'string');
  const attention = (item: unknown) => item == null || (record(item) &&
    (item.responsible_operator === 'owner' || item.responsible_operator === 'lieutenant') &&
    typeof item.next_action === 'string' && Boolean(item.next_action.trim()));
  const children = (item: unknown) => item === undefined || (Array.isArray(item) && item.every(child =>
    record(child) && typeof child.key === 'string' && typeof child.title === 'string'));
  if (!record(value) || !Array.isArray(value.items) || !value.items.every(group => record(group) &&
      typeof group.group_id === 'string' && typeof group.state === 'string' &&
      typeof group.stop_acknowledged === 'boolean' &&
      Number.isSafeInteger(group.revision) && Number(group.revision) > 0 &&
      record(group.request) && typeof group.request.assignment === 'string' &&
      typeof group.request.owning_task_ref === 'string' && record(group.request.operator_route) &&
      typeof group.request.operator_route.model === 'string' && text(group.operator_conversation_id) &&
      children(group.request.children) && children(group.available_children) &&
      text(group.report) && checkpoint(group.working_checkpoint) && attention(group.attention) &&
      (group.stop_error == null || (record(group.stop_error) && typeof group.stop_error.error === 'string')) &&
      Array.isArray(group.members) && group.members.every(member => record(member) &&
        typeof member.key === 'string' && typeof member.state === 'string' && typeof member.phase === 'string' &&
        typeof member.respondent_conversation_id === 'string' && text(member.operator_conversation_id) &&
        text(member.inquiry_id) && (member.event_cursor == null ||
          (Number.isSafeInteger(member.event_cursor) && Number(member.event_cursor) > 0)) &&
        text(member.report) && checkpoint(member.working_checkpoint) && attention(member.attention)))) {
    throw new Error('Response has no valid supervision list');
  }
  return value.items as InquiryGroup[];
}

export function groupState(group: InquiryGroup): string {
  if (group.state === 'stopped') return group.stop_acknowledged ? 'Stopped' : 'Stopping conversations';
  return ({ active: 'Supervision enabled', provisioning: 'Preparing supervision', paused: 'Supervision paused',
    completed: 'Completed', needs_attention: 'Needs assistance' }[group.state] ?? group.state);
}

export function controlIntent(previous: GroupControlIntent | undefined, group: Pick<InquiryGroup, 'revision'>,
  action: GroupControlAction, key: () => string = () => crypto.randomUUID()): GroupControlIntent {
  // A changed read projection cannot turn a lost acknowledgement into another
  // operation. The original admitted request keeps its revision and identity.
  return previous?.action === action ? previous : {
    action, idempotency_key: key(), expected_event_cursor: group.revision,
  };
}

export function controlStateObserved(group: Pick<InquiryGroup, 'state'>, intent: GroupControlIntent): boolean {
  return group.state === ({ pause: 'paused', resume: 'active', stop: 'stopped' }[intent.action]);
}

export function confirmControl(value: unknown, identity: 'inquiry_id' | 'group_id', id: string, intent: GroupControlIntent) {
  const result = value as { [key: string]: unknown; control_receipt?: Partial<GroupControlIntent> & { event_id?: string; event_cursor?: number } } | null;
  const receipt = result?.control_receipt;
  if (result?.[identity] !== id || typeof result.state !== 'string' || !receipt ||
      receipt.idempotency_key !== intent.idempotency_key || receipt.action !== intent.action ||
      receipt.expected_event_cursor !== intent.expected_event_cursor ||
      typeof receipt.event_id !== 'string' || !receipt.event_id ||
      !Number.isSafeInteger(receipt.event_cursor) || Number(receipt.event_cursor) <= 0 ||
      (identity === 'inquiry_id' && typeof result.phase !== 'string') ||
      (identity === 'group_id' && typeof result.stop_acknowledged !== 'boolean')) {
    throw new Error('Response did not confirm the saved control');
  }
}

export function controlKey(id: string, action: GroupControlAction) {
  return `${id}:${action}`;
}

export function restoreControls(value: unknown): Record<string, GroupControlIntent> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('Unsupported saved inquiry controls');
  return Object.fromEntries(Object.entries(value).map(([key, intent]) => {
    if (!validControl(intent)) throw new Error('Unsupported saved inquiry control');
    // Older cockpit versions stored one control directly under the subject ID.
    return [key.endsWith(`:${intent.action}`) ? key : controlKey(key, intent.action), intent];
  }));
}

export function validControl(value: unknown): value is GroupControlIntent {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false;
  const intent = value as Record<string, unknown>;
  return controlActions.some(action => action === intent.action) &&
    typeof intent.idempotency_key === 'string' && intent.idempotency_key.length >= 8 &&
    Number.isSafeInteger(intent.expected_event_cursor) && Number(intent.expected_event_cursor) > 0;
}
