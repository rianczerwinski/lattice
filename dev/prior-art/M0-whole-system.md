# M0 — Whole-system conjunction: prior-art results

Module M0 of [SEARCH-PROGRAM.md](SEARCH-PROGRAM.md), searched 2026-09-26. It tests the whole-system claim in the Lattice README's "Product identity" and "Prior art and what Lattice takes from it" sections against consumer and prosumer chat clients, AI workbenches, and indie graph/canvas tools. This is a bounded engineering landscape search, not an exhaustive survey and not a patent search. Every classification below rests on a fetched primary source (repository, first-party docs, first-party blog, or the paper itself) unless it is explicitly labelled otherwise. "n.d." means not documented in the fetched primary source; it is absence of evidence, not evidence of absence.

## Verdict

The disconfirmation target is substantially hit. Shipped tools already combine multi-parent joins by reference (not thread copies) with per-invocation model choice across providers: [Canvas Chat](https://github.com/ericmjl/canvas-chat) (MIT, local-first in IndexedDB) does it in open source, and [Flowith](https://flowith.io/blog/context-playground/) does it as a hosted commercial canvas. "Conversation graph with real joins × arbitrary per-node model routing × local-first" is therefore no longer a distinguishing conjunction. What none of the verified candidates supply is the part of Lattice that sits beneath the graph. The first missing layer is declared per-parent projections recorded in an immutable, omission-typed context manifest. The second is durable, journaled execution through official consumer-subscription CLIs. The third is governed, evidence-triggered workflows and slices sharing one ledger with manual conversation. As the search program predicted for this outcome, Lattice's distinctive claim narrows to manifests, durable execution, and governed workflows, plus slice-as-query as a secondary claim. The integrated object still has no precedent. Its first three README differentiators (one-edge authorship, per-invocation routing, multi-parent composition) are now table stakes that Lattice shares with a visible indie category.

## 1. Closest prior art

### 1a. Disconfirmation hits: joins by reference plus per-invocation routing

| Candidate | Primary source | Classification | Mechanism that constrains Lattice | Not found in the fetched source |
|---|---|---|---|---|
| Canvas Chat (Eric Ma) | [blog, 2025-12-31](https://ericmjl.github.io/blog/2025/12/31/canvas-chat-a-visual-interface-for-thinking-with-llms/), [repo](https://github.com/ericmjl/canvas-chat) | **Direct predecessor** of the manual one-edge authoring loop | Infinite canvas DAG; multi-select several nodes, then reply to create a node connected to all of them. Context is "the union of all their ancestors, deduplicated", ordered by creation time. Per-send model choice across OpenAI, Anthropic, Google, Groq, GitHub Models, and Ollama through a stateless LiteLLM proxy. "All session data lives in IndexedDB"; `.canvaschat` JSON export. "Context Visualization: see which messages are included in your context." `/committee` multi-LLM synthesis and `/matrix` evaluation. MIT license. | Per-parent excerpt or summary selection (a join always takes whole ancestry); an immutable per-invocation record of the compiled payload; run durability; subscription routes (API keys only); workflow extraction |
| Flowith | [Context Playground, 2026-01-08](https://flowith.io/blog/context-playground/), [Canvas Evolved, 2026-04-01](https://flowith.io/blog/canvas-evolved-habitat/) | **Direct predecessor** (hosted, commercial) on the join × routing axis | Multi-select, then "Group Nodes" merges the context of all selected nodes as shared input. A cutting tool severs "links that carry irrelevant context", which is coarse edge-level projection. "Pick a specific model or multi-select several to run A/B tests." Agents fan out to subagents on the canvas. | Exact-context inspection (the first-party posts claim "transparent and traceable" work but document no payload view); local-first; durability semantics. The docs site was in redirect churn on 2026-09-26, so these rows rest on first-party blog posts. |
| obsidian-canvas-context (ff6347) | [repo](https://github.com/ff6347/obsidian-canvas-context) | **Component prior art**: typed join edges | Edge direction assigns each parent a role: "Connections from bottom to the top of a card are building the order of messages. Connections from the left or right side of a card are used as context." Provider and model are selected from settings. | The author calls it "pretty early stage" (3 stars); no preview; no durable record beyond the canvas file |
| Canvas LLM (Obsidian) | [plugin page](https://community.obsidian.md/plugins/canvas-llm), [repo](https://github.com/farlenkov/obsidian-canvas-llm) | **Component prior art**: per-node routing | "You can choose different model for each node", with ten or more providers plus OpenAI-compatible endpoints. Template nodes, file and web input nodes, and dialogue nodes with per-model "hidden memory". GPL-3.0. | Multi-parent join semantics n.d.; no preview |

### 1b. Join-mechanism precedents: how merges are computed

| Candidate | Primary source | Classification | Mechanism |
|---|---|---|---|
| Forky | [repo](https://github.com/ishandhanani/forky) | Component prior art | Git-style conversation DAG with SQLite persistence. Merge finds the lowest common ancestor, then extracts "facts, decisions, assumptions", computes semantic diffs, detects conflicts, and generates a merged response. Anthropic and OpenAI. Merging an ancestor into a descendant is blocked. |
| Branch Agent | [author's write-up, 2026-06-28](https://dev.to/harishkotra/branch-agent-git-style-branching-for-llm-conversations-5c61) | Component prior art | A per-branch `agentConfig` (system prompt, model, base URL, key, tools, temperature) enables a different provider per branch. Forks are pointer-based (`snapshotMessageId`, `parentBranchId`: "O(1), no copying"). A judge agent merges by writing a summary into the target branch as a system message. Convex cloud storage. |
| ContextBranch | [arXiv 2512.13914](https://arxiv.org/html/2512.13914v1) | Component prior art (research SDK) | Checkpoint, branch, switch, and inject. Checkpoints are immutable and content-addressed (SHA-256). Inject "selectively merges specific messages from source to target branches" under a formal branch-isolation property. |
| GitChat | [repo](https://github.com/DrustZ/GitChat) | Component prior art | Messages are nodes in a flowchart. Users route or unroute branches when creating a new chat, to "control the context provided to the LLM". Editing an earlier input cascades regeneration to all child nodes. Global model. |
| big-AGI Beam | [docs](https://big-agi.com/docs/multi-model-fusion), [issue #1173](https://github.com/enricoros/big-AGI/issues/1173) | Component prior art: sibling-fusion join with a documented input order | Beam scatters one prompt to N models and gathers with Fuse, Guided (user ticks a checklist), Compare, or Custom. The fusion model receives, in order, "the mode's system prompt", "the whole conversation, again", "each answer, one message per card, in card order", and "the mode's merge instruction". The fusion model is chosen independently. As of 2026-08-04, multi-chat panes share one app-level model; issue #1173 proposes per-conversation binding. |
| Open WebUI | [docs](https://docs.openwebui.com/features/chat-conversations/chat-features/multi-model-chats/) | Component prior art | Multi-model chats. "Merge Responses" sends all outputs plus the original prompt to a synthesizer, which is the model whose response is being viewed. The merged answer is stored with the chat. |
| Tangent (itsPreto) | [repo](https://github.com/itsPreto/tangent) | Adjacent analogue | "Excalidraw meets ComfyUI for LLMs". Branch, merge, compare, and discard, with local Ollama and Claude/ChatGPT export import. Merge mechanics n.d. |

### 1c. Lineage and ledger substrate precedents

| Candidate | Primary source | Classification | Mechanism |
|---|---|---|---|
| Simon Willison's `llm` 0.32+ (0.32 released 2026-07-30; 0.36 is current as of 2026-09-22) | [logging](https://llm.datasette.io/en/stable/logging.html), [fragments](https://llm.datasette.io/en/stable/fragments.html), [changelog](https://llm.datasette.io/en/stable/changelog.html) | **Component prior art**: closest local-first lineage substrate | Local SQLite with a "content-addressed message store". Each message is "identified by a hash of its content combined with that parent link" (BLAKE2b). A thread is "a named pointer at the message at the head"; a turn records "which model answered, options, token counts, timings" and points at input and output messages. Fork: "a new thread can point at any existing message", recorded in `threads.forked_from`. Fragments are SHA-256-deduplicated and logged per turn (`turn_fragments`). Every message has exactly one parent, so there is no join. |
| harn (burin-labs) | [repo](https://github.com/burin-labs/harn), [issue #8809, 2026-09-26](https://github.com/burin-labs/harn/issues/8809) | Component prior art (manifest recording); adjacent analogue at system level | An agent programming language and runtime. Per request, "the system prompt, the messages, the tool schemas and the context manifest are each recorded as content-addressed rows that the request's hashes resolve to". Local run history, portal inspection, replay, and a provider-neutral interface. The graph is programmed in advance rather than authored in conversation. The term "context manifest" collides with Lattice's. |
| mecatl (Stacklok) | [repo](https://github.com/stacklok/mecatl) | Enabler / adjacent (hand off to M2 and M3) | Cloud-native agent harness with "append-only event logs through pluggable stores"; request manifests appear in its issue tracker. Cluster-oriented rather than local-first. |
| SillyTavern | [prompts docs](https://docs.sillytavern.app/usage/prompts/) | Component prior art: post-hoc context truth | The "Prompt Itemization" view on an AI reply shows the elements that made up the request, after generation. Prompt Inspector extension. |
| Msty Studio | [responses docs](https://docs.msty.ai/studio/features/conversations/responses), [changelog](https://msty.ai/changelog), [Turnstiles](https://docs.msty.ai/studio/add-ons/turnstiles) | Adjacent analogue with several component overlaps | A local desktop client. Per-response "isolation" excludes a response "from being included in context sent to model during continued conversation"; context shields; regenerate with a newly selected model; Branch Explorer to name and compare branches (2.6.0, 2026-03-24); Crew Mode multi-persona group chat (2.5.0). Turnstiles are reusable multi-step workflows with per-step model, loops, conditions, and checkpoints that "pause execution for review" (vNext 2.7.0, 2026-04-29). Branching is tree-only. Turnstiles are authored in advance, and the fetched docs do not mention extracting one from a conversation. Context Explorer is documented as explaining "how context windows and token usage affect conversations", not as a per-call payload view. |

### 1d. Subscription-CLI conjunction (hand off to M2 and M4)

| Candidate | Primary source | Classification | Mechanism |
|---|---|---|---|
| node-banana PR #173 (merged 2026-09-26) | [PR](https://github.com/shrimbly/node-banana/pull/173), [repo](https://github.com/shrimbly/node-banana) | Component prior art for subscription-only official-CLI execution; adjacent analogue at system level | A chat agent that builds and edits node workflows. "Every turn runs on the user's existing Claude Code or Codex subscription through the vendor's official CLI, never on API credits", via the Claude Code binary through the Agent SDK or a long-lived `codex app-server`. Both routes "strip API keys from the child environment, confirm the login is a subscription, and check plan usage before and during a turn, stopping at the limit". The workflow nodes themselves call API-keyed media providers. The graph is a media-generation dataflow authored in advance. |
| claude-code-with-codex | [repo](https://github.com/fcakyon/claude-code-with-codex) | Adjacent analogue (different mechanism) | A local proxy that switches between Claude and ChatGPT subscriptions mid-conversation. It reads Codex's `auth.json` and translates requests to the Responses API, so it reuses credentials rather than invoking the official CLI. Prior thinking is carried to the next model "as plain tagged text". |
| claude-branch | [repo](https://github.com/Lcharvol/claude-branch) | Adjacent analogue | Branching for Claude Code sessions with its own SQLite and JSONL store, and it never modifies session files. Merge "summarizes the last 20 messages ... and injects this context". Claude only. |
| Claude Code (first party) | [issue #32631, open since 2026-03-09](https://github.com/anthropics/claude-code/issues/32631) | Material negative | The issue documents that `/fork`, `--fork-session`, and `/rewind` exist, while tree navigation, merge-back, and branch diff do not. |
| Hermes Agent subscription proxy (local clone) | `axis/chariots/hermes/website/docs/user-guide/features/subscription-proxy.md` | Enabler (for M2) | Exposes a Nous Portal OAuth subscription as an OpenAI-compatible local endpoint for other apps. |

### 1e. Program seeds classified as false friends or baseline

| Seed | Primary source | Classification | Why |
|---|---|---|---|
| LibreChat | [fork docs](https://www.librechat.ai/docs/features/fork) | Component prior art for projection vocabulary; false friend for join semantics | Fork "copies the messages you choose". Its three declared ancestry projections are a branch-level precedent for "exact projected portions": visible path only, path plus related branches, and all messages to or from a point (with a "start fork here" reversal). All of them are copies, and none is a join. |
| TypingMind | [fork docs](https://docs.typingmind.com/chat-management/fork-chats) | False friend | Forking creates a new chat that carries old context; no merge is documented. |
| Cherry Studio | [docs](https://cherryai.com/docs/en/advanced-basic/chat/model-compare-branches/) | False friend | Tree branching by reference ("the original path remains intact") and side-by-side multi-model comparison; combining responses into later context is n.d. |
| Jan | [repo](https://github.com/janhq/jan) | Enabler / false friend | Local-first multi-provider chat with MCP and an OpenAI-compatible local server; no graph. |
| AnythingLLM | [agent flows docs](https://docs.anythingllm.com/agent-flows/overview) | Adjacent analogue | Per-workspace LLM; Agent Flows are "a no-code way to build agentic skills" in a visual editor, built in advance. |
| Chatbot UI | [repo](https://github.com/mckaywrigley/chatbot-ui) | False friend | Multi-provider chat with branching, now on Supabase cloud storage. |
| ContextTree | [author's write-up](https://dev.to/contexttree/i-built-a-visual-llm-canvas-where-every-branch-has-its-own-model-prompt-and-context-settings-468g) | Adjacent analogue | Per-node model, system prompt, history mode, and context budget, but "a child node only inherits its direct parent lineage — never siblings, never cousins". |
| AIbranch (`llm_meta_chat`) | [Zenodo v1.0.0, 2026-07-12](https://zenodo.org/records/21323025) | Adjacent analogue | A fork tree with in-thread cross-provider handoff and "cross-model context carryover". Rails and PostgreSQL, Apache-2.0. Tree only. |
| Nodea | [repo](https://github.com/Elliott-Crosby/Nodea) | False friend | A tree ("every message is a `node` with a single `parent_id`"), Claude only with automatic tier routing, on Supabase and Vercel. |
| RiverChat | [repo](https://github.com/HanzPo/riverchat) | Adjacent analogue | Fork graph with multi-model side-by-side responses through OpenRouter and Firestore; merge n.d. |
| Chat Stream (Obsidian) | [repo](https://github.com/rpggio/obsidian-chat-stream) | Adjacent analogue | Canvas note plus ancestors as context; OpenAI only; multi-parent handling n.d. |
| Caret (Obsidian) | [repo](https://github.com/jcollingj/caret) | Adjacent analogue (unmaintained) | "No longer being actively maintained". Its docs domain did not resolve. A search snippet from those docs says a canvas call uses only the longest lineage, which is a negative on joins that is not verified at a primary source. |
| canvas-chatbot (zendegani) | [repo](https://github.com/zendegani/canvas-chatbot) | Adjacent analogue | Canvas branching with a "Model Duel" and browser-local history; joins n.d. |

### 1f. Lineage ancestors and research

- [VisTrails](https://www.vistrails.org/index.php/Main_Page), unmaintained since 2018, is the disciplinary ancestor for "progressively discovered path → reusable workflow". It "maintains provenance of data products, of the workflows that derive these products and their executions" as a navigable version tree, and supports refining workflows "by analogy". Lattice's workflow-extraction phase instantiates this pattern for conversational invocations. Scientific-workflow provenance vocabulary belongs in the M1/M3 query lattice.
- [CanvasConvo / "Conversations in Space"](https://arxiv.org/abs/2605.15848) (revised 2026-09-15) surveys HCI branching systems (Graphologue, Sensecape, Luminate, Branchat, PromptCanvas, and others) and states: "Since the conversation is structured as a tree, it supported divergence but not merging." HCI research treats merging as an open gap, while indie tools already ship it. [Conversation Tree Architecture](https://arxiv.org/abs/2603.21278) formalizes upward merge of volatile branches.
- Dataflow notebooks such as [marimo](https://docs.marimo.io/guides/editor_features/dataflow/) are an enabler and ancestor for DAG-of-cells reactivity. They are not LLM-specific and belong to M1.

## 2. Comparison matrix

| System | Join semantics | Provider routing | Context inspectability | Local-first | Durability |
|---|---|---|---|---|---|
| **Lattice (README claim)** | New invocation whose manifest names selected contributions from several parents at exact revisions. Edited-join qualification on installed Claude is blocked by `reasoning_extraction` refusals (README, context-manifest section). | Per invocation: provider, model, harness, and effort through subscription CLI adapters only | Independently reconstructed preview before execution; immutable manifest with omission-typed states and declared provider-boundary proof limits | Yes (local service, SQLite ledger, content-addressed blobs) | Leased, journaled, idempotent attempts; checkpoints; resume |
| Canvas Chat | Union of all ancestors of the selected nodes, deduplicated, by reference | Per send across 6 API providers and Ollama | Message-inclusion view; payload record n.d. | Yes (IndexedDB) | Storage only |
| Flowith | Group of selected nodes; edge cutting | Per node, multi-model A/B | n.d. | n.d. (hosted) | n.d. |
| obsidian-canvas-context | Typed edges (sequence vs lateral context) | Configured providers | n.d. | Yes (vault files) | Storage only |
| Canvas LLM (Obsidian) | n.d. | Per node, 10+ providers | n.d. | Yes (vault) | Storage only |
| Forky | LCA three-way semantic merge (summarized state) | Anthropic/OpenAI; per-branch n.d. | Summaries; inspection n.d. | Yes (SQLite) | Storage only |
| Branch Agent | Judge summary written into the target branch | Per branch (full agent config) | History reconstruction by tree walk | No (Convex) | Storage only |
| ContextBranch | Selective message inject (copy) across isolated branches | n.d. | Content-addressed checkpoints | Yes (JSON) | Immutable checkpoints |
| GitChat | Route or unroute branches into a new chat | Global | n.d. | n.d. | Storage only |
| big-AGI Beam | Sibling fusion with a documented input order | Fan-out across models; one app-level chat model | Fusion inputs documented; per-call record n.d. | Browser app | Storage only |
| Open WebUI | Synthesizer merge of parallel responses | Multi-model per turn | n.d. | Self-hosted | Storage only |
| Msty Studio | None (tree; clone with ancestors) | Per response via regenerate | Pre-send exclusion toggles (isolation, shields); token and tool metrics | Yes (desktop) | Turnstile checkpoints; restart durability n.d. |
| LibreChat | None; fork copies with 3 declared projection modes | Model switching | n.d. | Self-hosted | Storage only |
| `llm` 0.32+ | None (single-parent hash chain; fork by pointer) | Per turn | Full post-hoc inputs, fragments, and tools per turn | Yes (SQLite) | Content-addressed log; no run resume |
| harn | n/a (programmed agent runtime) | Provider-neutral | Content-addressed request rows incl. a "context manifest"; portal | Yes (local run history) | Sessions and replay |
| node-banana PR #173 | Dataflow nodes with typed handles (authored in advance) | Chat agent on official Claude Code / Codex subscription CLIs; nodes on keyed APIs | n.d. | Yes (JSON workflows) | n.d. |
| SillyTavern | None (timelines) | Multi-backend | Post-generation prompt itemization | Yes | Storage only |
| AIbranch / ContextTree / Nodea / Cherry Studio | None (tree) | Per node or in-thread handoff (Nodea: Claude only) | n.d. | Mixed (Postgres, Supabase, desktop) | Storage only |

Across these rows, the manifest dimension (omission-typed, provider-boundary-aware, immutable per invocation) and the durability dimension (journaled attempts with resume) are the columns where no M0 candidate matches Lattice. The join and routing columns are populated.

## 3. Whole-system claims that do not survive

1. **"Real multi-parent context composition rather than tree-only ancestry" as a differentiator.** Canvas Chat, Flowith, obsidian-canvas-context, Forky, Branch Agent, GitChat, and Tangent all compose context from more than one branch, and Canvas Chat does it by reference in a local-first open-source DAG. Only the narrower form survives (§4.2).
2. **"Arbitrary provider and model selection at each invocation" as a differentiator.** It is commonplace: Canvas Chat, Flowith, Canvas LLM, ContextTree, Branch Agent, `llm` (per turn), AIbranch, Msty, and Jan. It survives only in its subscription-CLI form (§4.3).
3. **Branching × multi-provider × local-first as a novel conjunction.** Canvas Chat (IndexedDB), `llm` 0.32 (SQLite, fork by pointer), Msty (desktop), and Tangent (Ollama) each occupy it.
4. **The Product-identity row "Ordinary chat: branching is absent or copies a thread opaquely."** That is accurate for ChatGPT's "Branch in new chat", LibreChat, and TypingMind. It is inaccurate as a description of the field: Cherry Studio, Msty, AIbranch, and Nodea branch in-tree by reference, and the canvas class joins. The honest contrast class for Lattice is the canvas-DAG chat class, not ordinary chat.
5. **Content-addressed immutable conversation storage as distinctive.** `llm` 0.32 (content-plus-parent hashes), ContextBranch (SHA-256 checkpoints), and harn (content-addressed request rows, including a construct it also calls a "context manifest") already do this.
6. **"Inspectable and editable context before execution" at message granularity.** Canvas Chat shows which messages are included; Msty offers per-response exclusion and context shields before sending; SillyTavern itemizes the prompt after generation. The claim survives only at the level of the exact compiled payload plus omission states plus provider-boundary proof limits (§4.1).
7. **Merge-by-synthesis as a novel join mechanism.** big-AGI Beam (four fusion modes with a documented input order), Open WebUI Merge Responses, Forky, Branch Agent, and claude-branch all do it, and it is the shape proposed in Claude Code issue #32631.
8. **The baseline Grafychat row's extension claim, "genuine joins".** Genuine joins now exist in the neighbouring canvas class, so the row no longer distinguishes Lattice. Grafychat's first-party docs URL cited in the README redirected off-domain on 2026-09-26 and its app page rendered only "Loading…". Third-party listings show the product still exists, so the baseline mechanism is not re-verified.
9. **Subscription-only official-CLI execution as unprecedented in graph tools.** node-banana PR #173, merged 2026-09-26, runs its chat agent through the official Claude Code and Codex CLIs, strips API keys, verifies the subscription, and stops at the plan limit. Only the per-node, journaled, cross-provider form survives (§4.3).
10. **"Extraction of a successful emergent path into a reusable workflow" as conceptually new.** VisTrails established exploration-history-to-workflow provenance in scientific visualization. LLM chat-distillation analogues exist as discovery hits, not verified. Only structural extraction from a typed invocation lattice survives, and no shipped chat client was found doing it.

## 4. Claims that survive

Each claim below is stated in its narrowest defensible form, with the nearest competitor and the module that must attack it next.

1. **Invocation-scale immutable context manifest with omission-typed states and declared provider-boundary proof limits.** "Not selected", "summarized", "superseded", "unavailable", and "silently unknown" are distinct recorded states, and the manifest names what the provider or harness injected that Lattice cannot see. Nearest: harn (content-addressed request records, including a "context manifest", but agent-programmed, with omission typing n.d.), `llm` 0.32 (full post-hoc turn inputs), SillyTavern itemization, and Canvas Chat's inclusion view. Confidence: moderate. **M1** must search the provenance and hypertext lineage for omission-typed records.
2. **Declared per-parent projections inside a join, with derivation-typed blocks so a summary cannot erase its source.** Nearest: ContextBranch (selective inject), obsidian-canvas-context (typed edges), Flowith (edge cutting), and LibreChat (declared fork projections, as copies). None records a per-parent excerpt or summary selection with derivation lineage in an immutable join record. **M1** owns this disconfirmation.
3. **A conversational graph whose nodes execute through official consumer-subscription CLIs as durable, leased, journaled, idempotent attempts, with no developer-API fallback.** Nearest: node-banana (official CLIs, but only for the chat agent, with no journaled attempts documented), claude-code-with-codex (credential proxy), and claude-branch (single provider). **M2** owns this. node-banana's release shows the subscription-only posture is spreading into shipped open source, so this claim will decay the fastest.
4. **Governed, evidence-triggered role routing and challenger-gated closure in the same ledger as manual one-edge conversation.** The nearest workflow objects in this ecology are Msty Turnstiles (checkpoints pause for human review, not evidence-triggered) and AnythingLLM Agent Flows (built in advance). Neither shares a ledger with free conversation. **M6** owns this.
5. **Slices as saved queries over one lattice, with external identity transfer, instead of copied conversations.** Nearest: `llm` threads as head pointers and Branch Agent's pointer forks, both navigational rather than query-defined. Perplexity Spaces could not be verified. Confidence: moderate.
6. **The integrated object**, restated without the non-surviving parts: a local-first conversational lattice whose joins are declared projections compiled into immutable omission-typed manifests, executed durably through official subscription CLIs, governed by evidence-triggered workflow packs, and exposed through query-defined slices. No candidate supplies more than two of these five components.

## 5. Build posture

**Proceed as distinct, and compose mechanisms from the canvas-DAG and ledger precedents instead of re-inventing them.** None of the verified candidates is a viable substrate to extend. All of them are API-key clients without manifests or durable execution, and none exposes an execution-backend seam in its fetched docs. Several supply mechanisms worth taking:

- Treat Canvas Chat's rule, "union of all ancestors, deduplicated", as the named naive baseline preset for a join, and make Lattice's declared projection demonstrably better than it. Its multi-select-then-reply gesture is the proven interaction grammar for the cockpit's join, and it is MIT-licensed.
- Compare Lattice's block identity against `llm` 0.32's content-plus-parent hash schema. Consider `logs.db` as an import source alongside the Octopus importer, since it is a local, content-addressed history of multi-provider turns.
- Express big-AGI Beam's Fuse, Guided, Compare, and Custom modes, with their documented input order, as join recipes at the workflow-pack level rather than as bespoke features.
- Adopt LibreChat's three fork-projection options as vocabulary for ancestry presets in the manifest editor.
- Refresh the README's prior-art table in the synthesis pass: re-scope the Grafychat row; add Canvas Chat, Flowith, `llm` 0.32, big-AGI Beam, and Msty Studio; and move "per-invocation routing" and "multi-parent composition" from the differentiator list to shared category features.

**Flip condition.** The posture flips to **extend/compose** if a maintained local-first join-capable client (Canvas Chat is the leading candidate) exposes a stable backend or plugin seam through which Lattice could supply manifest compilation and execution, and the operator prefers that UX. Lattice would then become the kernel and ledger behind someone else's canvas. Separately, Lattice's claims **narrow to §4.4–§4.5** if any of Msty, Flowith, Canvas Chat, or `llm` ships per-invocation immutable manifests with omission states and per-parent projections, or if node-banana or a peer generalizes official-CLI routing to per-node journaled execution. Both are observable in those projects' changelogs.

## 6. Coverage statement

Searched 2026-09-26. Local seeds were checked first. The intake shelf and `axis/chariots/` hold no clone for this module's ecology; the only relevant local material was Hermes Agent's subscription-proxy doc, which is routed to M2. The search used 39 web queries and about 50 first-party fetches, with ordinary search and documentation fetches only: no gated-site scraping, no retries against 403 responses, and no bursts. **This search is not exhaustive.** M0 is the fastest-rotting module, and the joins claim moved during the lifetime of the README's baseline table.

### Query ledger

| # | Family | Query (abbreviated) | Material result |
|---|---|---|---|
| 1 | Conjunction | canvas chat merge branches multiple parents, model per node | Canvas Chat, Canvas LLM, ContextTree, CanvasConvo, CTA |
| 2 | Exact | "conversation graph" LLM chat branch merge open source | Forky, Branch Agent, GitChat, RiverChat, AIbranch |
| 3 | Seed | big-AGI Beam scatter/gather fusion | Beam docs; issue #1173 (no per-chat model binding) |
| 4 | Baseline | grafychat canvas 2026 | Product exists (third-party); first-party docs unresolvable |
| 5 | Ecosystem | Obsidian canvas LLM multiple parents, Caret, Chat Stream | canvas-context (typed edges), Chat Stream, Caret |
| 6 | Seed | Open WebUI merge responses | MOA synthesizer merge |
| 7–9 | Seed | Msty branching, Context Explorer, Turnstiles | Isolation, shields, Branch Explorer, Turnstiles; Context Explorer is not a payload view |
| 10–11 | Seed | Flowith multi-node context, model per node | Group Nodes, link cutting, per-node models (blog-verified) |
| 12 | Seed | TypingMind fork | Copy fork |
| 13 | Seed | Poe multi-bot | Primary 403; unresolved |
| 14 | Seed | LobeChat branching modes | Primary docs mid-migration; unresolved |
| 15 | Seed | Cherry Studio branching/compare | Tree by reference; compare |
| 16 | Ecosystem | Show HN branching chat merge DAG 2026 | AIbranch, CTA, Hatz and ParallelWorks (unverified) |
| 17 | Chain | AIbranch GitHub | Zenodo record; ContextBranch |
| 18 | Exact | "context manifest" invocation exact inputs | harn, mecatl, integrity/manifest-signing papers (unfetched) |
| 19 | Exact | "conversational lattice" | No product collision; "Lattice" guardrails paper (name only) |
| 20 | Exact | "prompt lineage" / "context lineage" | PROV-based Prompt Provenance Model, MemLineage, execution-lineage paper (all unfetched; routed to provenance track) |
| 21 | Chain | Caret sparkle parent nodes | Longest-lineage rule (snippet; docs domain dead) |
| 22 | Category | LMCanvas merge | Primary unresolvable; canvas-chatbot |
| 23 | Conjunction | canvas branching × Claude Code/Codex subscription | node-banana #173, claude-code-with-codex, OpenCove, Nodea |
| 24 | Conjunction | local-first branching multiple parents desktop | Claude Code #32631 (negative); Tavern Studio and YeeroAI (unverified) |
| 25 | Ecosystem | awesome LLM UI lists | awesome-llm-web-ui, every-chatgpt-gui, llm-canvas (no new class) |
| 26 | Component | SillyTavern prompt itemization | Post-generation composition view |
| 27–28 | Seed | tldraw computer multiple inputs | Existence confirmed; mechanism unverified at primary |
| 29 | First party | ChatGPT "Branch in new chat" | Community-forum evidence only (not fetched) |
| 30 | Chain | Nodea GitHub | Nodea (tree), claude-branch |
| 31–32 | Seed | Jan; AnythingLLM agent flows | Local chat; flows authored in advance |
| 33 | Category | LLM workbench fork/replay/diff provenance local-first | Prompt-comparison workbenches, Mantra, ForkSCOPE (no new class) |
| 34 | Mechanism | "what the model saw" context inspection | MCPJam context meter; "context sculpting" term collision (mutable rewrite; false friend) |
| 35 | Chain | itsPreto tangent | Tangent |
| 36 | Mechanism | chat → reusable workflow extraction | Claude-skill distillation and dialog-workflow extraction paper (unfetched) |
| 37 | Ancestor | VisTrails | Exploration version-tree provenance |
| 38 | Saturation | multi-model group chat roundtable local | Roundtable apps, CoChat: no new relationship class |
| 39 | Saturation | LLM notebook cells dataflow model per cell | marimo, ipyflow: no new relationship class |

**Saturation.** Families 38 (multi-model group chat) and 39 (dataflow notebooks) were meaningfully different from the canvas and client families, and each added no new relationship class, mechanism, or close candidate. The closest sources were citation-chained: Canvas Chat, LMCanvas, and Canvas LLM through family 1; AIbranch to Zenodo and ContextBranch; Nodea to claude-branch; and CanvasConvo's related-work section, which added only HCI systems already covered by M1's seeds.

**Unresolved seeds and hits (not classified).** These are recorded as discovery-only or unreachable and dropped from classification: Poe multi-bot chat (403), Perplexity Spaces (403), LobeChat branching modes (docs rendered empty), LMCanvas (404 or empty render), Grafychat mechanism (docs redirect off-domain), tldraw computer mechanism (JS-only pages), and Caret's multi-parent rule (docs domain ENOTFOUND). Search-result-only hits that were not fetched: Hatz, ParallelWorks, Tavern Studio, YeeroAI, llm-canvas, chat-tree-canvas, Mantra, CoChat, MCPJam, the Prompt Provenance Model, Context-to-Execution Integrity (arXiv 2607.06000), and the dialog-workflow extraction paper (arXiv 2502.17321).

**Weakly covered.** Closed hosted products behind logins (Flowith internals, Poe, Perplexity); Chinese-language ecosystem venues for Cherry Studio and LobeChat; mobile apps; Discord and forum communities; direct HN and lobsters archive search (only reached through the web search engine); enterprise suites. All capability claims come from documentation and author write-ups, not from hands-on trials or source reading. For example, Canvas Chat's deduplicated-union rule is taken from its author's blog rather than from its context builder's code.

**Handoffs.** M1: omission-typed manifests, per-parent projection with derivation typing, ContextBranch and `llm` block identity, and VisTrails and dataflow-notebook ancestry. M2: node-banana's official-CLI subscription gate, claude-code-with-codex's credential-proxy alternative, the Hermes subscription proxy, and mecatl's event logs. M4: OpenCove (canvas workspace for Claude Code and Codex that restores agent state after restart) and Claude Code's fork and rewind surface. Provenance tripwire tally: M0 surfaced provenance-style systems (harn, `llm` 0.32, mecatl) as close *component* competitors on the manifest dimension, but not as closest whole-system competitors. That counts as one module toward the promotion tripwire, which still needs a second module.
