<script lang="ts">
  import { onMount } from 'svelte';
  import { ApiError, post } from '../api';

  export let inquiryId: string;
  export let eventCursor: number;
  export let acceptsDirection: boolean;
  export let onSaved: () => Promise<void>;

  type Direction = { content: string; expected_event_cursor: number; idempotency_key: string };
  const key = `lattice.asker-direction.v1:${inquiryId}`;
  const describe = (cause: unknown) => cause instanceof Error ? cause.message : String(cause);
  let draft = '';
  let pending: Direction | null = null;
  let open = false;
  let ready = false;
  let busy = false;
  let error = '';
  let message = '';

  function save(): boolean {
    try {
      localStorage.setItem(key, JSON.stringify({ draft, pending }));
      return true;
    } catch (cause) {
      error = `Direction could not be saved locally. ${describe(cause)}`;
      return false;
    }
  }

  onMount(() => {
    try {
      const raw = localStorage.getItem(key);
      if (raw) {
        const stored = JSON.parse(raw);
        if (typeof stored?.draft !== 'string' || (stored.pending !== null && (
            typeof stored.pending?.content !== 'string' || !stored.pending.content.trim()
            || typeof stored.pending.idempotency_key !== 'string' || stored.pending.idempotency_key.length < 8
            || !Number.isSafeInteger(stored.pending.expected_event_cursor) || stored.pending.expected_event_cursor < 1))) {
          throw new Error('Saved direction is invalid');
        }
        draft = stored.draft;
        pending = stored.pending;
        open = pending !== null;
      }
      ready = true;
    } catch (cause) {
      error = describe(cause);
      open = true;
    }
  });

  async function send() {
    if (!ready || busy || (!pending && (!acceptsDirection || !draft.trim()))) return;
    error = ''; message = '';
    if (!pending) {
      pending = { content: draft, expected_event_cursor: eventCursor, idempotency_key: crypto.randomUUID() };
      if (!save()) { pending = null; return; }
    }
    busy = true;
    try {
      const result = await post<{ event_id: string; event_cursor: number }>(
        `/api/v1/inquiries/${encodeURIComponent(inquiryId)}/direction`, pending);
      if (!result?.event_id || typeof result.event_id !== 'string'
          || !Number.isSafeInteger(result.event_cursor) || result.event_cursor <= pending.expected_event_cursor) {
        throw new Error('The service did not confirm the saved direction');
      }
      pending = null; draft = '';
      if (save()) message = 'Direction saved for the next compatible asker turn.';
      await onSaved();
    } catch (cause) {
      error = `Could not confirm this direction. ${describe(cause)}`;
      if (cause instanceof ApiError && [409, 422].includes(cause.status)) {
        draft = pending?.content ?? draft;
        pending = null;
        save();
        await onSaved();
      }
    } finally { busy = false; }
  }
</script>

{#if acceptsDirection || pending || error || message}
  <details bind:open>
    <summary>Direct asker</summary>
    {#if error}<p class="surface-failure" role="alert">{error}</p>{/if}
    {#if message}<p role="status">{message}</p>{/if}
    <form on:submit|preventDefault={send} aria-label="Direct asker">
      <label>Direction<textarea value={pending?.content ?? draft} rows="3" maxlength="200000"
        disabled={busy || !ready || Boolean(pending) || !acceptsDirection}
        on:input={event => { draft = event.currentTarget.value; save(); }}></textarea></label>
      <button type="submit" disabled={busy || !ready || (!pending && (!acceptsDirection || !draft.trim()))}>
        {busy ? 'Confirming direction…' : pending ? 'Retry direction confirmation' : 'Save direction'}
      </button>
    </form>
  </details>
{/if}

<style>
  details { margin:.6rem 0; }
  label { display:block; }
  textarea { display:block; width:100%; box-sizing:border-box; margin:.4rem 0 .6rem; }
</style>
