<script lang="ts">
  import { onMount } from 'svelte';
  import { api, ApiError, post } from '../api';

  export let projectId: string;
  export let selectedConversationId: string | null;
  export let onCreated: () => Promise<void>;

  type Provider = { provider_code: string; harness: string; installed: boolean; supported_models: string[]; available_models?: string[]; listed_family_models?: Record<string, string>; available_efforts?: string[] };
  type Participant = { key: string; provider: string; model: string; effort: string; assignment: string };
  type Draft = { assignment: string; authorization: string; lieutenant: string; participants: Participant[]; includeSelected: boolean; web: boolean; pending: Record<string, unknown> | null };
  const storageKey = `lattice.inquiry-creation.v1:${projectId}`;
  let draft: Draft = { assignment: '', authorization: 'Consult the selected models about this assignment using supplied material and, when enabled, public web research. Preserve independent opinions and retained evidence. No unrelated private material, new destinations, publication or developer API billing.',
    lieutenant: 'gpt-6.2-sol', participants: [{ key: 'participant-1', provider: 'anthropic', model: 'latest:opus', effort: 'high', assignment: '' }],
    includeSelected: false, web: true, pending: null };
  let providers: Provider[] = [];
  let routeError = '';
  let error = '';
  let storageError = '';
  let busy = false;
  let open = false;
  let ready = false;
  const failure = (cause: unknown) => cause instanceof Error ? cause.message : String(cause);
  const familyPrefix = 'latest:';
  const efforts = (provider?: Provider) => provider?.available_efforts ?? ['low', 'medium', 'high', 'xhigh', 'max', 'ultra'];
  const selectedID = (provider: Provider | undefined, selection: string) => {
    const candidate = selection.trim();
    if (!candidate.startsWith(familyPrefix)) return candidate;
    const families = provider?.listed_family_models;
    const family = candidate.slice(familyPrefix.length);
    return families && Object.hasOwn(families, family) ? families[family] : undefined;
  };
  const googleEffort = (provider: string, model: string | undefined) =>
    provider === 'google' ? model?.match(/-(low|medium|high|xhigh)$/)?.[1] : undefined;
  const validFamilyChoices = (route: Provider) => {
    const families = route.listed_family_models;
    return families === undefined || (families !== null && typeof families === 'object' && !Array.isArray(families)
      && Object.entries(families).every(([family, model]) => /^[a-z][a-z0-9-]*$/.test(family)
        && typeof model === 'string' && (route.available_models ?? route.supported_models).includes(model)));
  };

  function save(): boolean {
    try { localStorage.setItem(storageKey, JSON.stringify(draft)); storageError = ''; return true; }
    catch (cause: unknown) { storageError = `Inquiry draft could not be saved: ${failure(cause)}`; return false; }
  }

  function edit(index: number, field: 'provider' | 'model' | 'effort' | 'assignment', value: string) {
    draft.participants = draft.participants.map((p, n) => {
      if (n !== index) return p;
      const next = { ...p, [field]: value,
        ...(field === 'provider' ? { model: providers.find(route => route.provider_code === value)?.supported_models[0] ?? '' } : {}) };
      const suffix = googleEffort(next.provider, selectedID(providers.find(route => route.provider_code === next.provider), next.model));
      if (suffix) next.effort = suffix;
      return next;
    });
    save();
  }

  function add() {
    draft.participants = [...draft.participants, { key: 'participant-' + crypto.randomUUID(), provider: 'openai', model: 'gpt-6.2-sol', effort: 'high', assignment: '' }];
    save();
  }

  async function loadRoutes() {
    routeError = '';
    try {
      const routes = await api<Provider[]>('/api/v1/routes');
      if (!Array.isArray(routes) || !routes.every(route => route && typeof route.provider_code === 'string' &&
          typeof route.harness === 'string' && typeof route.installed === 'boolean' &&
          Array.isArray(route.supported_models) && route.supported_models.every(model => typeof model === 'string') &&
          (route.available_models === undefined || (Array.isArray(route.available_models) && route.available_models.every(model => typeof model === 'string'))) &&
          (route.available_efforts === undefined || (Array.isArray(route.available_efforts) && route.available_efforts.length > 0 && route.available_efforts.every(effort => typeof effort === 'string'))) &&
          validFamilyChoices(route))) throw new Error('Response has no valid provider list');
      providers = routes.filter(route => route.installed).map(route => ({ ...route,
        supported_models: route.available_models ?? route.supported_models }));
    } catch (cause: unknown) { routeError = `Model choices unavailable: ${failure(cause)}`; }
  }

  async function create() {
    busy = true; error = '';
    try {
      if (!draft.pending) {
        const id = crypto.randomUUID();
        const target = draft.includeSelected && selectedConversationId
          ? await api<{ owning_task_ref: string }>(`/api/v1/conversations/${encodeURIComponent(selectedConversationId)}?limit=1`) : null;
        const children = draft.participants.map(participant => {
          const provider = providers.find(route => route.provider_code === participant.provider);
          if (!provider) throw new Error(`Provider ${participant.provider} is unavailable. Choose another provider or retry model choices.`);
          const model = selectedID(provider, participant.model);
          if (!model) throw new Error(`Model family ${participant.model} is unavailable for ${participant.provider}.`);
          const effort = googleEffort(provider.provider_code, model) ?? participant.effort;
          if (!efforts(provider).includes(effort)) throw new Error(`Choose a supported reasoning effort for ${model}.`);
          return { key: participant.key, title: model + ' / inquiry',
            assignment: participant.assignment.trim() || draft.assignment.trim(), route: {
              provider: provider.provider_code, harness: provider.harness, model,
              effort,
              execution_profile: draft.web ? 'research-fresh' : 'compiled-fresh',
              network_policy: draft.web ? 'provider_managed' : 'disabled',
              response_transport: ['openai', 'xai'].includes(provider.provider_code) ? 'native-text' : 'structured',
              tools: draft.web ? (provider.provider_code === 'anthropic' ? ['WebSearch', 'WebFetch'] :
                provider.provider_code === 'xai' ? ['web_search', 'web_fetch'] :
                provider.provider_code === 'google' ? ['read_url'] : ['web_search']) : [],
            } };
        });
        const lieutenant = selectedID(providers.find(route => route.provider_code === 'openai'), draft.lieutenant);
        if (!lieutenant) throw new Error(`Lieutenant model family ${draft.lieutenant} is unavailable.`);
        draft.pending = { project_id: projectId, owning_task_ref: target?.owning_task_ref ?? 'task:inquiry:' + id,
          assignment: draft.assignment.trim(), authorization: draft.authorization.trim(), idempotency_key: id,
          operator_route: { provider: 'openai', harness: 'codex', model: lieutenant, effort: 'high',
            execution_profile: 'conversation-operator', response_transport: 'native-text', tools: ['lattice_inquiry'] },
          members: target ? [{ key: 'selected', respondent_conversation_id: selectedConversationId, assignment: draft.assignment.trim() }] : [], children };
        if (!save()) { draft.pending = null; return; }
      }
      const admitted = await post<{ group_id: string; request: { project_id: string; idempotency_key: string } }>('/api/v1/inquiry-groups', draft.pending);
      if (!admitted || typeof admitted.group_id !== 'string' || admitted.request?.project_id !== projectId ||
          admitted.request?.idempotency_key !== draft.pending?.idempotency_key) throw new Error('Creation acknowledgment does not identify the original inquiry');
      draft.pending = null; draft.assignment = ''; save(); open = false;
      await onCreated();
    } catch (cause: unknown) {
      error = `Could not confirm inquiry creation: ${failure(cause)}`;
      if (cause instanceof ApiError && cause.status === 422) { draft.pending = null; save(); }
      else if (draft.pending && cause instanceof ApiError && [400, 409].includes(cause.status)) {
        // A handler can fail after reserving the group. Allow edits only when
        // a complete authoritative list proves this key was never admitted.
        try {
          const current = await api<{ items: Array<{ request: { idempotency_key: string } }> }>(`/api/v1/inquiry-groups?project_id=${encodeURIComponent(projectId)}`);
          if (!Array.isArray(current.items) || !current.items.every(group => typeof group.request?.idempotency_key === 'string')) throw new Error('Creation reconciliation unavailable');
          if (!current.items.some(group => group.request.idempotency_key === draft.pending?.idempotency_key)) { draft.pending = null; save(); }
        } catch (reconciliation: unknown) { error += ` Original request retained: ${failure(reconciliation)}`; }
      }
    } finally { busy = false; }
  }

  onMount(() => {
    try {
      const raw = localStorage.getItem(storageKey);
      if (raw) {
        const saved = JSON.parse(raw) as Draft;
        if (!saved || typeof saved.assignment !== 'string' || typeof saved.authorization !== 'string' ||
            typeof saved.lieutenant !== 'string' || typeof saved.web !== 'boolean' || typeof saved.includeSelected !== 'boolean' ||
            !Array.isArray(saved.participants) || saved.participants.length > 64 || !saved.participants.every(p =>
              p && ['key', 'provider', 'model', 'effort', 'assignment'].every(field => typeof p[field as keyof Participant] === 'string')) ||
            (saved.pending !== null && (typeof saved.pending !== 'object' || Array.isArray(saved.pending) || saved.pending.project_id !== projectId))) throw new Error('Unsupported saved inquiry');
        draft = saved; open = Boolean(draft.pending);
      }
    } catch (cause: unknown) { storageError = `Saved inquiry unavailable: ${failure(cause)}`; }
    ready = true;
    void loadRoutes();
  });
</script>

<details bind:open>
  <summary>Start a supervised inquiry</summary>
  <p>A lieutenant conducts the assignment with a separate asker for each participant. You can enter any conversation and return to it later.</p>
  {#if error}<p role="alert" class="surface-failure">{error}</p>{/if}
  {#if storageError}<p role="alert" class="surface-failure">{storageError}</p>{/if}
  {#if routeError}<p role="alert" class="surface-failure">{routeError}</p><button class="quiet" type="button" on:click={loadRoutes}>Retry model choices</button>{/if}
  {#if draft.pending}<p role="status">The original request is saved. Retry confirmation to recover its result without creating a second inquiry.</p>{/if}
  <form on:submit|preventDefault={create} aria-label="New supervised inquiry">
    <fieldset disabled={busy || Boolean(draft.pending) || !ready}>
      <label>Assignment<textarea rows="4" value={draft.assignment} on:input={event => { draft.assignment = event.currentTarget.value; save(); }} required></textarea></label>
      <label>Lieutenant model<input value={draft.lieutenant} list="inquiry-lieutenant-models" on:input={event => { draft.lieutenant = event.currentTarget.value; save(); }} required /></label>
      <datalist id="inquiry-lieutenant-models">{#each Object.keys(providers.find(p => p.provider_code === 'openai')?.listed_family_models ?? {}) as family}<option value={familyPrefix + family}></option>{/each}</datalist>
      {#if draft.lieutenant.trim().startsWith(familyPrefix)}<p>Model to pin: {selectedID(providers.find(p => p.provider_code === 'openai'), draft.lieutenant) ?? 'Family unavailable'}</p>{/if}
      <small>The lieutenant and askers use the isolated Codex subscription route.</small>
      {#if selectedConversationId}<label class="check"><input type="checkbox" bind:checked={draft.includeSelected} on:change={event => { draft.includeSelected = event.currentTarget.checked; save(); }} />Include the selected conversation with its existing history</label>{/if}
      <h3>Participants</h3>
      {#each draft.participants as participant, index (participant.key)}
        {@const provider = providers.find(p => p.provider_code === participant.provider)}
        {@const selected = selectedID(provider, participant.model)}
        {@const effort = googleEffort(participant.provider, selected)}
        <fieldset class="participant"><legend>Participant {index + 1}</legend>
          <div class="model-choice">
            <label>Provider<select value={participant.provider} on:change={event => edit(index, 'provider', event.currentTarget.value)} required>
              <option value="" disabled>Choose provider</option>{#each providers as provider}<option value={provider.provider_code}>{provider.provider_code}</option>{/each}
            </select></label>
            <label>Model<input value={participant.model} list={`inquiry-models-${participant.key}`} on:input={event => edit(index, 'model', event.currentTarget.value)} required /></label>
            <datalist id={`inquiry-models-${participant.key}`}>
              {#each Object.keys(provider?.listed_family_models ?? {}) as family}<option value={familyPrefix + family}></option>{/each}
              {#each provider?.supported_models ?? [] as model}<option value={model}></option>{/each}
            </datalist>
          </div>
          {#if participant.model.trim().startsWith(familyPrefix)}<p>Model to pin: {selected ?? 'Family unavailable'}</p>{/if}
          {#if effort}
            <p>Reasoning: {effort} · selected by this model variant</p>
          {:else}
            <label>Reasoning<select value={participant.effort} on:change={event => edit(index, 'effort', event.currentTarget.value)}>
              {#if !efforts(provider).includes(participant.effort)}<option value={participant.effort} disabled>{participant.effort} · unavailable</option>{/if}
              {#each efforts(provider) as effort}<option value={effort}>{effort}</option>{/each}
            </select></label>
          {/if}
          <label>Participant assignment <small>(leave blank to use the main assignment)</small><textarea rows="2" value={participant.assignment} on:input={event => edit(index, 'assignment', event.currentTarget.value)}></textarea></label>
          <button class="quiet" type="button" on:click={() => { draft.participants = draft.participants.filter(p => p.key !== participant.key); save(); }}>Remove participant {index + 1}</button>
        </fieldset>
      {/each}
      <button class="quiet" type="button" disabled={draft.participants.length >= (draft.includeSelected ? 63 : 64)} on:click={add}>Add participant</button>
      <label class="check"><input type="checkbox" checked={draft.web} on:change={event => { draft.web = event.currentTarget.checked; save(); }} />Allow public web research for new participants</label>
      <label>Source and action boundaries<textarea rows="3" value={draft.authorization} on:input={event => { draft.authorization = event.currentTarget.value; save(); }} required></textarea></label>
    </fieldset>
    <button class="send" disabled={busy || !ready || (!draft.pending && ((draft.participants.length > 0 && (Boolean(routeError) || !providers.length)) || !draft.assignment.trim() || !draft.authorization.trim() || !draft.lieutenant.trim() || (!draft.participants.length && !(draft.includeSelected && selectedConversationId))))}>{busy ? 'Confirming inquiry…' : draft.pending ? 'Retry creation confirmation' : 'Start supervised inquiry'}</button>
  </form>
</details>

<style>
  details { margin:1rem 0; } fieldset { border:0; padding:0; margin:0; min-width:0; }
  label { display:block; margin:.6rem 0; } textarea,input:not([type="checkbox"]),select { display:block; width:100%; box-sizing:border-box; margin-top:.3rem; }
  .participant { margin:.8rem 0; padding:.7rem; border:1px solid var(--line,#30353e); }
  .model-choice { display:grid; grid-template-columns:minmax(6rem,1fr) minmax(8rem,2fr); gap:.8rem; }
  .check { display:flex; align-items:center; gap:.5rem; } small { opacity:.75; }
  @media(max-width:600px) { .model-choice { grid-template-columns:1fr; gap:0; } }
</style>
