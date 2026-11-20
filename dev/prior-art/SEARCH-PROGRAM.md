# Lattice prior-art search program

Modularized search program for the finished Lattice product. Each module is a distinct problem-space ecology — a community with its own vocabulary, venues, and shipped systems — and each is dispatchable as one bounded search session. Constructed under the advisory-panel carve recorded in the session of 2026-09-26; searches are designed here, not yet executed.

Scope claim being audited: a local-first, cross-provider, progressively authored conversational lattice with exact context manifests, durable subscription execution, resumable local runs, a response-first daily-driver cockpit, governed evidence-gated research workflows, and a federation of persistent per-domain agents.

## Ground rules for every module

- **Local seeds first.** The intake shelf already holds close prior art as inspectable clones: `sui/flux/intake/tether/`, `smithers/` (+ `smithers-ontology/`), `eliza/`, `honcho/`, `mechaclaude/`, `MiroFish/`; plus the distilled notes in `cloud-agent/`, `system-architecture/`, `hermes-agent/`, and `token-killswitch/SURVEY.md`. Read the relevant clone before searching the web for its category.
- **Seeds must resolve.** Every named candidate below is a search seed, not an established fact. A seed counts as prior art only when its primary source (repo, docs, paper) is fetched and its mechanism compared. An unresolvable seed is recorded as generated-not-retrieved and dropped.
- **Lattice's own README prior-art table is the baseline.** gptel, Grafychat, Loom, ChainForge/PromptChainer, Langfuse, Phoenix, Smithers, MIRACLE, berrypicking, session-CLIR, Rewrite–Retrieve–Read, TREC Total Recall, query-expansion failure analysis, multi-agent debate, blackboard architectures. Module searches extend this table; re-deriving it is wasted budget. Citation-chain forward and backward from these.
- **Classify every close candidate**: identical / direct predecessor / component prior art / adjacent analogue / enabler / false friend (per the prior-art skill's step 4).
- **Record queries and material negatives** so coverage is auditable. Stop at bounded saturation: two successive meaningfully different query families adding no new relationship class.
- **External-surface discipline.** Ordinary web search and documentation fetches only; no gated-site scraping, no bursts.

Per-module output contract: comparison matrix on the module's named dimensions → claims that survive / don't survive → build posture (extend / compose / supersede / distinct) → coverage statement. A final synthesis pass merges module results into an updated whole-product novelty boundary and refreshes the README prior-art table.

---

## M0 — Whole-system conjunction

**Claim.** The integrated object: conversational graph authorship one edge at a time × arbitrary per-invocation provider/model routing × exact inspectable context before execution and immutable lineage after × durable local execution × extraction of emergent paths into workflows. Lattice's README argues no single precedent supplies this; this module stress-tests that claim as of now.

**Ecology.** Consumer and prosumer LLM chat clients, "AI workbench" products, and Show-HN-grade indie tools. This is where a shipped competitor would appear first, and it moves fast — the README's table skews academic/OSS and predates several product cycles.

**Seeds (verify).** Msty, big-AGI (its multi-model "Beam"), LibreChat, TypingMind, Chatbot UI forks, Open WebUI, Jan, Cherry Studio, Poe (multi-bot threads), Perplexity Spaces, Flowith, AnythingLLM.

**Query lattice.** Exact: "conversation graph", "chat DAG", "branching chat multi-model", "conversational lattice", "context manifest", "prompt lineage". Category: "multi-model chat client", "LLM workbench", "canvas chat". Conjunctions: branching × multi-provider × local-first; branch-join × context-inspection; conversation-graph × provenance. Ecosystems: awesome-llm-ui lists, alternativeto clusters around ChatGPT clients, HN/lobsters "Show HN" archives.

**Disconfirmation target.** A shipped client that already does true multi-parent joins with declared projections (not thread copies) plus per-node provider routing. If found, Lattice's distinctive claim narrows to manifests + durable execution + governed workflows.

---

## M1 — Conversational graph substrate and context sculpture

**Claim components.** Multi-parent joins compiled from named blocks; content-addressed context blocks with status/lineage; the context manifest as immutable ordered account distinguishing not-selected / summarized / superseded / unavailable / unknown; slices as saved queries rather than copies; replay/fork/diff over invocations.

**Ecology.** Three adjacent communities: (1) branching-generation UIs and canvas tools; (2) HCI research on non-linear LLM interfaces; (3) the hypertext/argumentation lineage that invented most of these mechanisms decades ago.

**Seeds (verify).** UIs: Loom, gptel, Grafychat, SillyTavern timelines, Obsidian canvas + Copilot-style plugins, Rivet, Flowise, LangFlow, ComfyUI (the graph-authoring UX pattern generally). Research: Sensecape (UIST '23), Graphologue, Tree-of-Thought UIs, "exploring alternatives with LLMs" CHI/UIST papers. Ancestors: Xanadu transclusion (content-addressed reuse), Engelbart NLS, IBIS/gIBIS argumentation graphs, Trellis?, NoteCards, VIKI; version-control DAG semantics (merge = declared join); Observable/reactive-notebook dataflow.

**Query lattice.** Mechanism: "multi-parent merge conversation", "transclusion LLM context", "content-addressed prompt blocks", "conversation version control", "branch and merge chat history". Older vocabulary: transclusion, hypertext node-link models, argumentation schemes, issue-based information systems. Adjacent: CRDT documents (as enabler, not analogue), literate programming, Jupyter provenance extensions. Conjunctions: manifest × "what did the model actually see"; context-diff × replay.

**Dimensions for the matrix.** Join semantics (copy vs projection), context truth (rendered-prompt inspectability), block identity (hash vs reference), post-hoc immutability, slice-vs-copy.

**Disconfirmation target.** An existing system where a summary provably cannot erase its source (derivation-typed blocks) — that specific invariant is one of Lattice's sharpest claims.

---

## M2 — Provider-neutral subscription execution kernel

**Claim components.** Consumer-subscription CLI adapters as the only provider routes; leased, journaled attempts; idempotent `ExecutionSubmission` (same key + same bytes = same invocation); binary attestation (hash-pinned CLIs, requalification on change); typed failure taxonomy (auth vs exhausted vs outage vs semantic); no developer-API fallback.

**Ecology.** Split and partly gray. The API-key world (gateways/routers) is mature and well-documented; the subscription-CLI-automation world is thin, young, and lives in GitHub READMEs and Discord threads rather than papers. Search both, and treat the gap itself as a finding.

**Seeds (verify).** Gateways (adjacent, different auth world): LiteLLM, OpenRouter, Portkey, Helicone, Kong AI gateway. Harness wrappers: OpenCode, goose, aider, claude-squad, mechaclaude (local clone — session instrumentation and control-plane prior art), Claude Agent SDK / Codex exec headless modes (first-party docs). Durability semantics: Temporal activities, Restate, DBOS, Inngest, Hatchet (idempotency keys, exactly-once, journaled execution); Kubernetes Lease API; Sidekiq/Temporal dedup. Attestation: in-toto, SLSA, TUF, Sigstore (binary identity and provenance for the thing you're about to execute).

**Query lattice.** Exact: "subscription CLI orchestration", "Claude Code headless automation", "codex exec wrapper", "multi-CLI agent runner". Mechanism: idempotency key exactly-once submission; lease-based work claim; append-only execution journal; binary attestation before execute. Conjunctions: consumer-subscription × durable-execution; CLI-harness × receipts. Disciplinary ancestors: batch schedulers, print-spooler/job-control semantics, transactional outbox.

**Dimensions.** Auth surface (API key vs consumer subscription), execution durability, receipt/journal fidelity, provider-identity attestation, failure typing.

**Disconfirmation target.** A maintained tool already offering durable journaled execution *over subscription CLIs specifically* — that conjunction is Lattice's claim; either half alone is commonplace.

---

## M3 — Durable-run control plane

**Claim components.** Project-declared semantic unit populations (never filesystem-inferred); checkpoint/resume that never repeats admitted units and never mixes revisions; evidence classes at creation (durable_evidence / durable_report / checkpoint / disposable / sensitive) with default-durable; guardian-owned foreground process groups as an explicit ownership boundary; status projections answering complete/active/remaining/failed + safe-to-interrupt.

**Ecology.** Workflow engines, scientific pipelines, ML experiment tracking, and the older checkpoint/restart literature. Mature, heavily documented; the risk here is drowning, so search the *conjunctions*, not the category.

**Seeds (verify).** Smithers (local clone + ontology — closest known relative), Temporal, Restate, DBOS, Nextflow `-resume`, Snakemake, Prefect, Dagster (its asset/materialization model vs evidence classes), Airflow, Make/Bazel content-addressed reuse, MLflow, W&B, DVC, Pachyderm, LangGraph checkpointers, HTCondor DAGMan, SLURM checkpoint/restart, DMTCP/BLCR (process-level ancestors), pueue (task queue floor).

**Query lattice.** Mechanism: content-bound task reuse; resumable pipeline semantic units; artifact lifecycle classification; "safe interruption" contracts; run identity binding (code+config+inputs). Conjunctions: personal/local-first × durable runs (most engines assume clusters/teams — the local-single-operator slice is the gap to probe); evidence-class taxonomy × workflow artifacts. Older vocabulary: checkpoint/restart, transaction logs, write-ahead logging, records-retention classification (the disposable/evidence split has a records-management ancestor).

**Dimensions.** Unit semantics ownership (engine vs project), resume correctness guarantees, artifact classing, process-ownership honesty, status truthfulness.

**Disconfirmation target.** Any system where "bytes present ≠ authorized inputs" is an enforced boundary (Lattice's bound-population rule) — likely absent, and its absence is part of the novelty statement.

---

## M4 — Daily-driver agent workbench

**Claim components.** Response-first conversation as the center with workspace/files/terminal/diffs/runs as contextual instruments; in-flow exact-action approvals; project switching with unread state and preserved drafts; provider harnesses as replaceable leased engines behind one owned UX; recorded fallbacks to native interfaces as product evidence; break-glass access.

**Ecology.** The hottest, fastest-moving module: AI IDEs, agent managers, terminal reimaginations, and multi-session mission-control tools. Product-analyst territory — first-party docs and changelogs over papers, and expect the landscape to have moved since any training data.

**Seeds (verify).** Cursor, Windsurf, Zed AI, Continue, VS Code Copilot agent mode, OpenHands, cmux (named by Tether — inspect), Wave terminal, Warp, Conductor, Crystal, claudia/opcode, the OSS "Claude Code UI/webui" cluster, Devin's UI, Amp, Sculptor?, mechaclaude (local clone — observe/control of live sessions, permission-mode driving, rewind/fork from outside the harness). HCI ancestors: mixed-initiative interaction (Horvitz '99), attention/interruption management literature, Rooms/workspaces research.

**Query lattice.** Category: "agent manager", "AI coding cockpit", "multi-agent mission control", "Claude Code frontend". Mechanism: approval attached to exact action; agent session multiplexing; unread/attention model for background agents; fallback/parity tracking. Conjunctions: conversation-first × repository tools; approvals × streaming; multi-provider × one workbench. Include the **authority/approvals track** here: permission-prompting UX (SOUPS literature), sandboxing (E2B, sandboxed dev containers), object-capability discipline (recorded panel dissent: if these searches keep bouncing off security literature, promote authority to its own module).

**Dimensions.** Center of gravity (editor vs conversation), harness relationship (owns model loop vs leases official harness), approval granularity, multi-session continuity, break-glass posture.

**Disconfirmation target.** A product already treating *official subscription harnesses* as replaceable engines behind an owned daily UX (most competitors own the loop against APIs instead) — this is Lattice's most falsifiable market bet.

---

## M5 — Document co-creation and anchored threads

**Claim components (the horizon Lattice has deferred, plus its selection gestures).** Conversation pane beside a document; selection-anchored threads where agent replies land beside the text; deliberate projection of document context per invocation (selected passage vs outline vs whole draft); comments stored apart from the Markdown; threads persisting across sessions and agents.

**Anchor: Tether (`sui/flux/intake/tether/`, cloned 2026-09-26).** Classify against Lattice as component prior art / direct predecessor for this module: local Markdown editor + agent CLI under the same OS account + persistent anchored threads + resolve lifecycle + Folio organizer + bundled agent skill with update-preserving customization. Inspect specifically: the range-anchoring mechanism and its robustness across edits; the CLI's "read only the relevant comments and document context" contract (their answer to token-scatter is a context-projection claim — compare directly to Lattice's manifest selection); the `.tether` export (threads as shareable artifact); the skill-update handshake. Also mine its README for ecosystem seeds (cmux, Wave already extracted).

**Ecology.** Document review/annotation systems, CSCW human-AI co-writing research, and code review as the oldest living thread-anchored-to-range practice.

**Seeds (verify).** Google Docs comments/suggestions (the interaction grammar), Word track changes, Hypothesis + W3C Web Annotation (fuzzy anchoring model — the hard sub-problem, solved and documented), CriticMarkup, Notion AI, Lex.page, iA Writer + agents?, Fermat, Wordcraft (Google PAIR), CoAuthor (Stanford), ReviewNB, Gerrit/GitHub PR review threads (range-anchored durable discussion), Overleaf comments, Ink & Switch essays (Peritext! — rich-text CRDT with comment anchoring).

**Query lattice.** Mechanism: robust annotation anchoring across edits; agent-in-document threaded review; comment-sidecar storage; selection-scoped agent context. Conjunctions: agent CLI × document comments; anchored threads × session persistence. Ancestors: marginalia/annotation systems, structured document review (technical editing workflows).

**Dimensions.** Anchor robustness, storage separation (sidecar vs in-band), agent access contract (CLI vs API vs plugin), thread lifecycle, context projection granularity.

**Disconfirmation target.** Anything beyond Tether already shipping agent-CLI-driven anchored doc review — if the space is populating fast, the horizon's build-vs-adopt posture flips toward adopting/integrating (e.g., Tether as the document surface with Lattice as executor — Tether is MIT).

---

## M6 — Governed research workflows

**Claim components.** Fixed recall floor + adaptive append-only amendments; deterministic searcher executing exact frozen bytes; result-derived terminology surfacing that proposes but never adjudicates; blinded countersearch triggered by stopping inclination (packet-blind challenger); evidence-typed bounded closure ("process executed and challenged", never "nothing exists"); native-language sandwich.

**Ecology.** Systematic-review automation, technology-assisted review (TAR/CAL) in e-discovery, high-recall IR research, and the new deep-research agent products. The TAR stopping-rule literature is the single richest vein: it is precisely "when may search stop, and who certifies it."

**Seeds (verify).** ASReview, Covidence/Rayyan, Elicit, Undermind, FutureHouse (PaperQA), SciSpace; Grossman & Cormack CAL line + TAR stopping-criteria papers (target-recall estimation, certification-by-sampling); TREC Total Recall & Legal tracks (already in baseline — chain forward); OpenAI/Google/Anthropic deep-research modes (their coverage/stopping behavior as documented); adversarial-collaboration and red-team evaluation designs; GOFAI blackboard-era mixed-initiative retrieval (MIRACLE already in baseline).

**Query lattice.** Mechanism: stopping rules high-recall retrieval; recall certification; query provenance/exact-bytes execution; blinded adversarial review; append-only search-strategy amendment (systematic-review protocols: PROSPERO registration + amendment discipline is a direct ancestor of the frozen-floor-plus-amendments shape). Conjunctions: LLM query generation × deterministic execution × receipt preservation; countersearch × closure. Native loop: CLIR query formulation, multilingual controlled vocabularies, translingual search (MIRACLE lineage).

**Dimensions.** Stopping authority (who may close), challenger independence (context/incentive vs model-name), amendment discipline, receipt fidelity, closure claim language.

**Disconfirmation target.** A TAR/systematic-review system already implementing adversarial (not statistical) stopping certification — statistical certification is standard; *blinded challenger* appears to be the novel move, so hunt hard for a precedent.

---

## M7 — Steward federation and persistent agent organization

**Claim components (from the 2026-09-24/25 design thread; not yet in Lattice canon).** Durable per-domain steward identities decoupled from models; fixed-membership shared spaces created on demand with stable identity; native agent-to-agent messaging with delivery/obligation state; event wakeups plus scheduled reflection; memory consolidation after work episodes; a separately budgeted reflective/"dreaming" mode; tool-enforced ownership boundaries (participation ≠ permission).

**Ecology.** Four converging literatures: actor systems, multi-agent frameworks, LLM memory, and the 30-year-old agent-communication-language corpus that already formalized most of the messaging semantics.

**Seeds (verify).** Actors: Orleans virtual actors + reminders (already cited in the design thread), Akka, Erlang/OTP supervision. Frameworks: AutoGen, CrewAI, LangGraph multi-agent, MetaGPT, CAMEL, elizaOS (local clone — runtime/plugin/persistent-character architecture), MiroFish/OASIS (local clone — agent-population orchestration), Claude agent teams / subagent orchestration (first-party docs). Protocols: MCP, Google A2A, ACP/BeeAI, AGNTCY. Memory: MemGPT/Letta (including its sleep-time-agent work — verify; direct "dreaming" precedent), Honcho (local clone — derived user-model tier), Zep, mem0, LangMem. Ancestors: KQML and FIPA-ACL speech-act messaging (delivery state, conversation policies — directly prefigure "request → owes an answer"), BDI agents (Jason/AgentSpeak), Linda tuple spaces, blackboard systems, CSCW shared-workspace research, Society of Mind. Local notes: `sui/flux/intake/cloud-agent/` (the 7-sphere factoring), `unified-memory-architecture.md`.

**Query lattice.** Mechanism: persistent agent identity across model swaps; agent inbox/outbox with obligation tracking; scheduled agent reflection; memory consolidation pipelines; capability-scoped multi-agent permissions. Conjunctions: per-domain stewards × personal knowledge base; agent messaging × durable ledger; sleep-time compute × personal agents. Category: "agent operating system" (AIOS et al.), "personal AI federation", "multi-agent memory". The **authority-enforcement track** recurs here (fixed membership enforced by tools, not prompts): object capabilities, ACL vs capability debates, sandbox-scoped agent identity.

**Dimensions.** Identity persistence mechanism, message semantics (delivery/obligation state vs fire-and-forget), wakeup economics, memory ownership (steward-private vs shared vs canonical), enforcement locus (prompt vs tool vs OS).

**Disconfirmation target.** A local-first shipped steward-per-domain product (cloud versions exist — Lindy-class agent teams, Copilot agents; verify the local/owned slice is genuinely empty). Also hunt the older term under which "dreaming" is commonplace: offline consolidation, idle-time processing, speculative execution of cognition.

---

## Cross-cutting provenance track (distributed by panel decision)

W3C PROV, OpenLineage, in-toto/SLSA attestation, event sourcing/CQRS, DVC/Pachyderm lineage — searched inside M2 (attestation), M3 (run lineage), M6 (evidence receipts), M1 (manifests), not as a standalone module. Panel dissent (claims analyst) recorded: if two or more module searches independently surface provenance systems as *closest* competitors, promote provenance to its own module and re-search.

## Execution protocol

1. One module = one dispatched bounded search session (order of value: M0 and M4 first — market-moving; then M5 — Tether is fresh and the horizon decision is live; then M7, M6, M2, M3, M1).
2. Each session starts from this file's frame + seeds, reads local clones before the web, and appends to a durable evidence ledger (`M<N>-ledger.md`: queries, hits, negatives) after every query family; the module report is derived from that ledger at the end. A session terminated by a provider limit therefore loses at most its active query family, and a restart resumes from the ledger rather than from the program.
3. Synthesis pass after all modules: merged comparison matrix, surviving whole-product novelty claims, README prior-art table refresh, and build-posture calls (extend/compose/supersede) per module — the Tether adopt-vs-build call and the provenance-promotion tripwire resolved explicitly.
4. Date-stamp everything; none of these searches is exhaustive, and M0/M4 rot fastest.
