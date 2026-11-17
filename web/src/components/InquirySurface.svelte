<script lang="ts">
  import { onMount, onDestroy } from 'svelte';
  import { api, post } from '../api';
  import { renderMarkdown } from '../renderMarkdown';

  export let projectId: string;
  export let selectedConversationId: string | null = null;
  type Inquiry = { inquiry_id: string; state: string; phase: string; operator_conversation_id: string; respondent_conversation_id: string; report: string | null; request: { assignment: string; owning_task_ref: string }; last_event: { kind: string; action?: { rationale: string } } | null };
  type Saved = { assignment: string; authorization: string; pending: Record<string, unknown> | null };
  const storageKey = `lattice.inquiries.v1:${projectId}`;
  let items: Inquiry[] = [];
  let loading = true;
  let error = '';
  let liveError = '';
  let persistenceError = '';
  let busy = '';
  let assignment = '';
  let authorization = 'Conduct this consultation within the respondent’s existing declared source and tool scope. Sol may inspect and operate this conversation. No new destinations, publication, developer API billing or unrelated private material.';
  let pending: Record<string, unknown> | null = null;
  let stream: EventSource | null = null;
  let destroyed = false;
  let refreshing: Promise<void> | null = null;
  let refreshAgain = false;
  const failure = (cause: unknown) => cause instanceof Error ? cause.message : String(cause);
  const link = (id: string) => `?project=${encodeURIComponent(projectId)}&conversation=${encodeURIComponent(id)}`;
  const label = (phase: string) => ({ operator_ready: 'Asker choosing next action', asker_running: 'Asker working', respondent_running: 'Respondent working', recovering_asker: 'Recovering asker', recovery_pending: 'Respondent needs recovery', needs_attention: 'Needs assistance', paused: 'Paused', stopped: 'Stopped', completed: 'Completed', waiting: 'Waiting' }[phase] ?? phase);

  function save(): boolean {
    try {
      localStorage.setItem(storageKey, JSON.stringify({ assignment, authorization, pending } satisfies Saved));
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
        try {
          const result = await api<{ items: Inquiry[] }>(`/api/v1/inquiries?project_id=${encodeURIComponent(projectId)}`);
          if (!Array.isArray(result.items)) throw new Error('Inquiry response has no item list');
          if (!destroyed) { items = result.items; error = ''; }
        } catch (cause: unknown) {
          if (!destroyed) error = `Inquiries unavailable: ${failure(cause)}`;
        }
      } while (refreshAgain && !destroyed);
    })();
    try { await refreshing; } finally { refreshing = null; loading = false; }
  }

  async function control(item: Inquiry, action: 'pause' | 'resume' | 'stop') {
    busy = item.inquiry_id;
    try {
      await post(`/api/v1/inquiries/${encodeURIComponent(item.inquiry_id)}/control`, { action, idempotency_key: crypto.randomUUID() });
      await refresh();
    } catch (cause: unknown) { error = `Could not ${action} this inquiry: ${failure(cause)}`; }
    finally { busy = ''; }
  }

  async function create() {
    if (!selectedConversationId) return;
    busy = 'create';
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
    finally { busy = ''; }
  }

  onMount(() => {
    try {
      const raw = localStorage.getItem(storageKey);
      if (raw) {
        const saved: Saved = JSON.parse(raw);
        if (typeof saved.assignment !== 'string' || typeof saved.authorization !== 'string' || (saved.pending !== null && typeof saved.pending !== 'object')) throw new Error('Unsupported saved inquiry draft');
        assignment = saved.assignment; authorization = saved.authorization; pending = saved.pending;
      }
    } catch (cause: unknown) { persistenceError = `Saved inquiry draft unavailable: ${failure(cause)}`; }
    void refresh();
    stream = new EventSource(`/api/v1/projects/${encodeURIComponent(projectId)}/events/stream?after=0`);
    for (const event of ['inquiry.created', 'inquiry.operator-request', 'inquiry.decision', 'inquiry.action-result', 'inquiry.settled', 'inquiry.control', 'conversation.request-admitted', 'conversation.execution-bound', 'conversation.round-completed', 'conversation.needs-attention']) stream.addEventListener(event, () => { void refresh(); });
    stream.onerror = () => { liveError = 'Live inquiry updates interrupted. Showing last retrieved state; reconnecting…'; };
    stream.onopen = () => { liveError = ''; void refresh(); };
  });
  onDestroy(() => { destroyed = true; stream?.close(); });
</script>

<section class="inquiry-surface" aria-label="Delegated inquiries">
  <header><h2>Delegated inquiries</h2><button class="quiet" disabled={loading} on:click={refresh}>Refresh inquiries</button></header>
  {#if error}<p role="alert" class="surface-failure">{error}{#if items.length} Displayed inquiries may be stale.{/if}</p>{/if}
  {#if liveError}<p role="status" class="surface-failure">{liveError}</p>{/if}
  {#if persistenceError}<p role="alert" class="surface-failure">{persistenceError}</p>{/if}
  {#if loading}<p class="muted">Loading inquiries…</p>{:else if !error && !items.length}<p class="muted">No delegated inquiries in this project.</p>{/if}
  {#each items as item (item.inquiry_id)}
    <article>
      <header><strong>{label(item.phase)}</strong><small>{item.request.owning_task_ref}</small></header>
      <p class="assignment">{item.request.assignment}</p>
      <nav aria-label="Inquiry conversations"><a href={link(item.respondent_conversation_id)}>Respondent conversation</a><a href={link(item.operator_conversation_id)}>Asker conversation</a></nav>
      {#if item.last_event?.action?.rationale}<p>{item.last_event.action.rationale}</p>{/if}
      <div class="actions">
        {#if item.state === 'active'}<button disabled={Boolean(busy)} on:click={() => control(item, 'pause')}>Pause asker</button>{/if}
        {#if item.state === 'paused' || item.state === 'needs_attention'}<button disabled={Boolean(busy)} on:click={() => control(item, 'resume')}>Resume asker</button>{/if}
        {#if !['completed', 'stopped'].includes(item.state)}<button disabled={Boolean(busy)} on:click={() => control(item, 'stop')}>Stop inquiry</button>{/if}
      </div>
      {#if item.report}<details open={item.state === 'needs_attention'}><summary>{item.state === 'completed' ? 'Result' : 'Latest report'}</summary><div class="markdown">{@html renderMarkdown(item.report)}</div></details>{/if}
    </article>
  {/each}
  {#if selectedConversationId}
    <details><summary>Delegate the selected conversation to Sol</summary>
      <p class="muted">Sol will conduct the consultation, ask follow-ups and handle recovery. You can enter either conversation or pause its asker.</p>
      <form on:submit|preventDefault={create}>
        <label>Inquiry assignment<textarea rows="4" bind:value={assignment} on:input={event => { assignment = event.currentTarget.value; save(); }} required></textarea></label>
        <label>Source and action boundaries<textarea rows="3" bind:value={authorization} on:input={event => { authorization = event.currentTarget.value; save(); }} required></textarea></label>
        <button disabled={Boolean(busy) || !assignment.trim() || !authorization.trim()}>{busy === 'create' ? 'Starting asker…' : 'Start Sol asker'}</button>
      </form>
    </details>
  {/if}
</section>

<style>
  .inquiry-surface { border-bottom:1px solid var(--border,#30353e); padding:1rem 0; }
  header,nav,.actions { display:flex; align-items:baseline; flex-wrap:wrap; gap:.75rem; }
  header { height:auto; min-height:0; padding:0; border:0; background:transparent; }
  header h2 { margin:0; font-size:1rem; } header small { opacity:.7; }
  a { color:var(--blue,#a8bddb); }
  article { border-top:1px solid var(--border,#30353e); padding:.8rem 0; }
  .assignment { white-space:pre-wrap; max-height:8rem; overflow:auto; }
  nav,.actions,details { margin:.6rem 0; } label { display:block; }
  textarea { display:block; width:100%; box-sizing:border-box; margin:.4rem 0 .8rem; }
</style>
