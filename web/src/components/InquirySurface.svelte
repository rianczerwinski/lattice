<script lang="ts">
  import { onMount, onDestroy } from 'svelte';
  import { api, ApiError, post } from '../api';
  import { controlIntent, controlStateObserved, groupState, parseInquiryGroups, validControl, type GroupControlAction, type GroupControlIntent, type InquiryGroup } from '../inquiryGroups';
  import { renderMarkdown } from '../renderMarkdown';
  import AskerDirection from './AskerDirection.svelte';
  import InquiryCreation from './InquiryCreation.svelte';

  export let projectId: string;
  export let selectedConversationId: string | null = null;
  type Inquiry = { inquiry_id: string; state: string; phase: string; event_cursor: number; operator_conversation_id: string; respondent_conversation_id: string; report: string | null; request: { assignment: string; owning_task_ref: string }; last_event: { kind: string; action?: { rationale: string } } | null; stop_errors?: string[] };
  type AskerControlTarget = Pick<Inquiry, 'inquiry_id' | 'state' | 'event_cursor'>;
  type Saved = { assignment: string; authorization: string; pending: Record<string, unknown> | null; groupControls?: Record<string, GroupControlIntent>; inquiryControls?: Record<string, GroupControlIntent> };
  const storageKey = `lattice.inquiries.v1:${projectId}`;
  let items: Inquiry[] = [];
  let groups: InquiryGroup[] = [];
  let groupError = '';
  let groupControlErrors: Record<string, string> = {};
  let groupBusy = new Set<string>();
  let groupControls: Record<string, GroupControlIntent> = {};
  let inquiryControls: Record<string, GroupControlIntent> = {};
  let inquiryControlErrors: Record<string, string> = {};
  let loading = true;
  let error = '';
  let liveError = '';
  let persistenceError = '';
  let inquiryBusy = new Set<string>();
  let creating = false;
  let assignment = '';
  let authorization = 'Conduct this consultation within the respondent’s existing declared source and tool scope. Sol may inspect and operate this conversation. No new destinations, publication, developer API billing or unrelated private material.';
  let pending: Record<string, unknown> | null = null;
  let stream: EventSource | null = null;
  let destroyed = false;
  let refreshing: Promise<void> | null = null;
  let refreshAgain = false;
  const failure = (cause: unknown) => cause instanceof ApiError ? `HTTP ${cause.status}: ${cause.message}` : cause instanceof Error ? cause.message : String(cause);
  const link = (id: string) => `?project=${encodeURIComponent(projectId)}&conversation=${encodeURIComponent(id)}`;
  const label = (phase: string) => ({ operator_ready: 'Asker choosing next action', asker_queued: 'Asker waiting to start', respondent_queued: 'Respondent waiting to start', asker_running: 'Asker working', respondent_running: 'Respondent working', recovering_asker: 'Recovering asker', recovery_pending: 'Respondent needs recovery', needs_attention: 'Needs assistance', paused: 'Paused', stopping: 'Stopping conversations', stopped: 'Stopped', completed: 'Completed', waiting: 'Waiting' }[phase] ?? phase);
  $: grouped = new Set(groups.flatMap(group => group.members.map(member => member.inquiry_id).filter(Boolean)));
  $: standalone = items.filter(item => !grouped.has(item.inquiry_id));

  function save(): boolean {
    try {
      localStorage.setItem(storageKey, JSON.stringify({ assignment, authorization, pending, groupControls, inquiryControls } satisfies Saved));
      persistenceError = '';
      return true;
    } catch (cause: unknown) {
      persistenceError = `Inquiry draft could not be saved: ${failure(cause)}`;
      return false;
    }
  }

  async function refresh(): Promise<void> {
    if (destroyed) return;
    if (refreshing) { refreshAgain = true; return refreshing; }
    refreshing = (async () => {
      do {
        refreshAgain = false;
        const [inquiries, supervision] = await Promise.allSettled([
          api<{ items: Inquiry[] }>(`/api/v1/inquiries?project_id=${encodeURIComponent(projectId)}`),
          api<unknown>(`/api/v1/inquiry-groups?project_id=${encodeURIComponent(projectId)}`).then(parseInquiryGroups),
        ]);
        if (destroyed) return;
        if (inquiries.status === 'fulfilled' && Array.isArray(inquiries.value.items)) {
          items = inquiries.value.items; error = '';
          reconcileAskerControls(items);
        } else error = `Inquiries unavailable: ${inquiries.status === 'rejected' ? failure(inquiries.reason) : 'response has no item list'}`;
        if (supervision.status === 'fulfilled') {
          groups = supervision.value; groupError = '';
          let reconciled = false;
          for (const group of groups) {
            const intent = groupControls[group.group_id];
            if (intent && controlStateObserved(group, intent)) { delete groupControls[group.group_id]; reconciled = true; }
          }
          if (reconciled) { groupControls = { ...groupControls }; save(); }
          reconcileAskerControls(groups.flatMap(group => group.members));
        } else groupError = `Supervision unavailable: ${failure(supervision.reason)}`;
      } while (refreshAgain && !destroyed);
    })();
    try { await refreshing; } finally { refreshing = null; loading = false; }
  }

  function reconcileAskerControls(targets: Array<{ inquiry_id: string | null; state: string }>) {
    let reconciled = false;
    for (const { inquiry_id: id, state } of targets) {
      const intent = id && inquiryControls[id];
      if (id && intent && controlStateObserved({ state }, intent)) {
        delete inquiryControls[id];
        reconciled = true;
      }
    }
    if (reconciled) { inquiryControls = { ...inquiryControls }; save(); }
  }

  async function control(item: AskerControlTarget, action: GroupControlAction) {
    inquiryBusy = new Set([...inquiryBusy, item.inquiry_id]);
    delete inquiryControlErrors[item.inquiry_id]; inquiryControlErrors = { ...inquiryControlErrors };
    const intent = controlIntent(inquiryControls[item.inquiry_id], { revision: item.event_cursor }, action);
    inquiryControls = { ...inquiryControls, [item.inquiry_id]: intent };
    // As with group controls, an explicit stop remains available when browser
    // storage is unavailable. The server's receipt remains authoritative.
    save();
    try {
      const result = await post<Inquiry>(`/api/v1/inquiries/${encodeURIComponent(item.inquiry_id)}/control`, intent);
      delete inquiryControls[item.inquiry_id]; inquiryControls = { ...inquiryControls }; save();
      if (!controlStateObserved(result, intent)) inquiryControlErrors = { ...inquiryControlErrors,
        [item.inquiry_id]: `The original ${action} request was handled; the asker is now ${label(result.phase)}. Review its current state before a new control.` };
    } catch (cause: unknown) {
      if (cause instanceof ApiError && [400, 409, 422].includes(cause.status)) {
        delete inquiryControls[item.inquiry_id]; inquiryControls = { ...inquiryControls }; save();
      }
      inquiryControlErrors = { ...inquiryControlErrors, [item.inquiry_id]: `Could not confirm ${action}: ${failure(cause)}` };
    } finally {
      await refresh();
      inquiryBusy.delete(item.inquiry_id); inquiryBusy = new Set(inquiryBusy);
    }
  }

  async function controlGroup(group: InquiryGroup, action: GroupControlAction) {
    groupBusy = new Set([...groupBusy, group.group_id]);
    delete groupControlErrors[group.group_id]; groupControlErrors = { ...groupControlErrors };
    const intent = controlIntent(groupControls[group.group_id], group, action);
    groupControls = { ...groupControls, [group.group_id]: intent };
    // A browser-storage fault must not prevent an explicit stop. Server-side
    // admission and the observed group state remain authoritative after reload.
    save();
    try {
      const result = await post<InquiryGroup>(`/api/v1/inquiry-groups/${encodeURIComponent(group.group_id)}/control`, intent);
      delete groupControls[group.group_id]; groupControls = { ...groupControls }; save();
      if (!controlStateObserved(result, intent)) groupControlErrors = { ...groupControlErrors,
        [group.group_id]: `The original ${action} request was handled; supervision is now ${groupState(result)}. Review its current state before a new control.` };
    } catch (cause: unknown) {
      if (cause instanceof ApiError && [400, 409, 422].includes(cause.status)) {
        delete groupControls[group.group_id]; groupControls = { ...groupControls }; save();
      }
      groupControlErrors = { ...groupControlErrors, [group.group_id]: `Could not confirm ${action}: ${failure(cause)}` };
    } finally {
      await refresh();
      groupBusy.delete(group.group_id); groupBusy = new Set(groupBusy);
    }
  }

  async function create() {
    if (!selectedConversationId) return;
    creating = true;
    try {
      const target = await api<{ owning_task_ref: string }>(`/api/v1/conversations/${encodeURIComponent(selectedConversationId)}?limit=1`);
      const request = { project_id: projectId, owning_task_ref: target.owning_task_ref, respondent_conversation_id: selectedConversationId, assignment: assignment.trim(), authorization: authorization.trim() };
      const previous = pending && { ...pending };
      if (previous) delete previous.idempotency_key;
      if (JSON.stringify(previous) !== JSON.stringify(request)) pending = { ...request, idempotency_key: crypto.randomUUID() };
      if (!save()) return;
      await post('/api/v1/inquiries', pending);
      pending = null; assignment = ''; save();
      await refresh();
    } catch (cause: unknown) { error = `Could not start the asker: ${failure(cause)}`; }
    finally { creating = false; }
  }

  onMount(() => {
    try {
      const raw = localStorage.getItem(storageKey);
      if (raw) {
        const saved: Saved = JSON.parse(raw);
        if (typeof saved.assignment !== 'string' || typeof saved.authorization !== 'string' || (saved.pending !== null && typeof saved.pending !== 'object')) throw new Error('Unsupported saved inquiry draft');
        assignment = saved.assignment; authorization = saved.authorization; pending = saved.pending;
        if (saved.groupControls !== undefined) {
          if (!saved.groupControls || typeof saved.groupControls !== 'object' || Array.isArray(saved.groupControls) ||
              !Object.values(saved.groupControls).every(validControl)) throw new Error('Unsupported saved supervision controls');
          groupControls = saved.groupControls;
        }
        if (saved.inquiryControls !== undefined) {
          if (!saved.inquiryControls || typeof saved.inquiryControls !== 'object' || Array.isArray(saved.inquiryControls) ||
              !Object.values(saved.inquiryControls).every(validControl)) throw new Error('Unsupported saved asker controls');
          inquiryControls = saved.inquiryControls;
        }
      }
    } catch (cause: unknown) { persistenceError = `Saved inquiry draft unavailable: ${failure(cause)}`; }
    void refresh();
    stream = new EventSource(`/api/v1/projects/${encodeURIComponent(projectId)}/events/stream?after=0`);
    for (const event of ['inquiry.created', 'inquiry.operator-request', 'inquiry.decision', 'inquiry.action-result', 'inquiry.settled', 'inquiry.control', 'inquiry.checkpoint', 'inquiry.direction', 'inquiry.stop-pending', 'inquiry.stop-error', 'inquiry.stop-ack', 'inquiry-group.created', 'inquiry-group.operator-bound', 'inquiry-group.member-linked', 'inquiry-group.member-created', 'inquiry-group.scheduling', 'inquiry-group.checkpoint', 'inquiry-group.control', 'inquiry-group.settled', 'inquiry-group.stop-error', 'inquiry-group.stop-ack', 'conversation.request-admitted', 'conversation.execution-bound', 'attempt.running', 'conversation.round-completed', 'conversation.needs-attention']) stream.addEventListener(event, () => { void refresh(); });
    stream.onerror = () => { liveError = 'Live inquiry updates interrupted. Showing last retrieved state; reconnecting…'; };
    stream.onopen = () => { liveError = ''; void refresh(); };
  });
  onDestroy(() => { destroyed = true; stream?.close(); });
</script>

{#snippet askerControls(item: AskerControlTarget, allowStop: boolean)}
  {@const id = item.inquiry_id}
  {#if inquiryControlErrors[id]}<p role="alert" class="surface-failure">{inquiryControlErrors[id]}</p>{/if}
  <div class="actions">
    {#if item.state === 'active'}<button disabled={inquiryBusy.has(id)} on:click={() => control(item, 'pause')}>{inquiryControls[id]?.action === 'pause' ? 'Retry pause request' : 'Pause asker'}</button>{/if}
    {#if item.state === 'paused' || item.state === 'needs_attention'}<button disabled={inquiryBusy.has(id)} on:click={() => control(item, 'resume')}>{inquiryControls[id]?.action === 'resume' ? 'Retry resume request' : 'Resume asker'}</button>{/if}
    {#if allowStop && !['completed', 'stopped'].includes(item.state)}<button disabled={inquiryBusy.has(id)} on:click={() => control(item, 'stop')}>{inquiryControls[id]?.action === 'stop' ? 'Retry stop request' : 'Stop inquiry'}</button>{/if}
  </div>
{/snippet}

<section class="inquiry-surface" aria-label="Delegated inquiries">
  <header><h2>Delegated inquiries</h2><button class="quiet" disabled={loading} on:click={refresh}>Refresh inquiries</button></header>
  {#if error}<p role="alert" class="surface-failure">{error}{#if items.length} Displayed inquiries may be stale.{/if}</p>{/if}
  {#if liveError}<p role="status" class="surface-failure">{liveError}</p>{/if}
  {#if persistenceError}<p role="alert" class="surface-failure">{persistenceError}</p>{/if}
  {#if groupError}<p role="alert" class="surface-failure">{groupError}{#if groups.length} Displayed supervision may be stale.{/if}</p>{/if}
  {#if loading}<p class="muted">Loading inquiries…</p>{:else if !error && !groupError && !items.length && !groups.length}<p class="muted">No delegated inquiries in this project.</p>{/if}
  {#each groups as group (group.group_id)}
    <article class="supervision" aria-label={`Supervision: ${group.request.assignment}`}>
      <header><h3>Lieutenant · {group.request.operator_route?.model ?? 'Model unavailable'}</h3><strong>{groupState(group)}</strong></header>
      <p class="assignment">{group.request.assignment}</p>
      <p class="muted">Pause holds new coordination. Stop interrupts the lieutenant, askers and respondents.</p>
      {#if group.operator_conversation_id}<a href={link(group.operator_conversation_id)}>Lieutenant conversation</a>
      {:else}<p class="muted">Lieutenant conversation is not connected yet.</p>{/if}
      {#if group.stop_error}<p role="alert" class="surface-failure">Some conversations have not stopped: {group.stop_error.error}</p>{/if}
      {#if groupControlErrors[group.group_id]}<p role="alert" class="surface-failure">{groupControlErrors[group.group_id]}</p>{/if}
      <div class="actions">
        {#if group.state === 'active'}<button disabled={groupBusy.has(group.group_id)} on:click={() => controlGroup(group, 'pause')}>{groupControls[group.group_id]?.action === 'pause' ? 'Retry pause request' : 'Pause supervision'}</button>{/if}
        {#if ['paused', 'needs_attention'].includes(group.state)}<button disabled={groupBusy.has(group.group_id)} on:click={() => controlGroup(group, 'resume')}>{groupControls[group.group_id]?.action === 'resume' ? 'Retry resume request' : 'Resume supervision'}</button>{/if}
        {#if !['completed', 'stopped'].includes(group.state)}<button disabled={groupBusy.has(group.group_id)} on:click={() => controlGroup(group, 'stop')}>Stop all conversations</button>{/if}
        {#if group.state === 'stopped' && !group.stop_acknowledged}<button disabled={groupBusy.has(group.group_id)} on:click={() => controlGroup(group, 'stop')}>Retry stopping conversations</button>{/if}
      </div>
      {#if group.working_checkpoint?.content}<details><summary>Lieutenant working checkpoint</summary><div class="markdown">{@html renderMarkdown(group.working_checkpoint.content)}</div></details>{/if}
      {#if group.report}<details open={group.state === 'needs_attention'}><summary>{group.state === 'completed' ? 'Inquiry result' : 'Lieutenant report'}</summary><div class="markdown">{@html renderMarkdown(group.report)}</div></details>{/if}
      {#each group.available_children ?? [] as child (child.key)}
        <section class="member"><strong>{child.title}</strong><p>Approved · waiting for the lieutenant to create this conversation.</p></section>
      {/each}
      {#each group.members as member (member.key)}
        <section class="member" aria-label={`Participant ${member.key}`}>
          <header><strong>{group.request.children?.find(child => child.key === member.key)?.title ?? member.key}</strong><span>{member.phase === 'unassigned' ? 'Not delegated yet' : label(member.phase)}</span></header>
          <nav aria-label={`${member.key} conversations`}><a href={link(member.respondent_conversation_id)}>Respondent conversation</a>{#if member.operator_conversation_id}<a href={link(member.operator_conversation_id)}>Asker conversation</a>{/if}</nav>
          {#if group.state === 'active' && member.inquiry_id && member.event_cursor != null}
            {@render askerControls({ inquiry_id: member.inquiry_id, event_cursor: member.event_cursor, state: member.state }, false)}
          {/if}
          {#if member.inquiry_id && member.event_cursor != null}
            <AskerDirection inquiryId={member.inquiry_id} eventCursor={member.event_cursor}
              acceptsDirection={!['completed', 'stopped'].includes(group.state) && !['completed', 'stopped'].includes(member.state)} onSaved={refresh} />
          {/if}
          {#if member.working_checkpoint?.content}<details><summary>Asker working checkpoint</summary><div class="markdown">{@html renderMarkdown(member.working_checkpoint.content)}</div></details>{/if}
          {#if member.report}<details><summary>Participant report</summary><div class="markdown">{@html renderMarkdown(member.report)}</div></details>{/if}
        </section>
      {/each}
    </article>
  {/each}
  {#each standalone as item (item.inquiry_id)}
    <article>
      <header><strong>{label(item.phase)}</strong><small>{item.request.owning_task_ref}</small></header>
      <p class="assignment">{item.request.assignment}</p>
      <nav aria-label="Inquiry conversations"><a href={link(item.respondent_conversation_id)}>Respondent conversation</a><a href={link(item.operator_conversation_id)}>Asker conversation</a></nav>
      {#if item.last_event?.action?.rationale}<p>{item.last_event.action.rationale}</p>{/if}
      {@render askerControls(item, true)}
      {#if item.phase === 'stopping' && item.stop_errors?.length}
        <p role="alert" class="surface-failure">{item.stop_errors.at(-1)}</p>
        <button disabled={inquiryBusy.has(item.inquiry_id)} on:click={() => control(item, 'stop')}>Retry stopping conversations</button>
      {/if}
      <AskerDirection inquiryId={item.inquiry_id} eventCursor={item.event_cursor}
        acceptsDirection={!['completed', 'stopped'].includes(item.state)} onSaved={refresh} />
      {#if item.report}<details open={item.state === 'needs_attention'}><summary>{item.state === 'completed' ? 'Result' : 'Latest report'}</summary><div class="markdown">{@html renderMarkdown(item.report)}</div></details>{/if}
    </article>
  {/each}
  <InquiryCreation {projectId} {selectedConversationId} onCreated={refresh} />
  {#if selectedConversationId}
    <details><summary>Delegate the selected conversation to Sol</summary>
      <p class="muted">Sol will conduct the consultation, ask follow-ups and handle recovery. You can enter either conversation or pause its asker.</p>
      <form on:submit|preventDefault={create} aria-label="Delegate selected conversation">
        <label>Inquiry assignment<textarea rows="4" bind:value={assignment} on:input={event => { assignment = event.currentTarget.value; save(); }} required></textarea></label>
        <label>Source and action boundaries<textarea rows="3" bind:value={authorization} on:input={event => { authorization = event.currentTarget.value; save(); }} required></textarea></label>
        <button disabled={creating || !assignment.trim() || !authorization.trim()}>{creating ? 'Starting asker…' : 'Start Sol asker'}</button>
      </form>
    </details>
  {/if}
</section>

<style>
  /* A second editor must not be covered by the main sticky composer. */
  :global(.conversation:has(.inquiry-surface details[open] form) .composer) { position:static; }
  .inquiry-surface { border-bottom:1px solid var(--border,#30353e); padding:1rem 0; }
  header,nav,.actions { display:flex; align-items:baseline; flex-wrap:wrap; gap:.75rem; }
  header { height:auto; min-height:0; padding:0; border:0; background:transparent; }
  header h2 { margin:0; font-size:1rem; } header small { opacity:.7; }
  header h3 { margin:0; font-size:.95rem; } .member { margin:.8rem 0 0; padding:.65rem; border-left:2px solid var(--border,#30353e); }
  a { color:var(--blue,#a8bddb); }
  article { border-top:1px solid var(--border,#30353e); padding:.8rem 0; }
  .assignment { white-space:pre-wrap; max-height:8rem; overflow:auto; }
  nav,.actions,details { margin:.6rem 0; } label { display:block; }
  textarea { display:block; width:100%; box-sizing:border-box; margin:.4rem 0 .8rem; }
</style>
