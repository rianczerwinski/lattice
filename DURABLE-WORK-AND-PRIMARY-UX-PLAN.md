# Lattice Durable Work Control Plane and Primary UX Plan

Status: active implementation plan for advancing Lattice 0.3.1 from its shipped conversation-first foundation into the ordinary owned interface for provider-backed coding and consequential local work.

## Purpose

Make Lattice the user-owned control plane for consequential computational and agentic work: every expensive or long-running operation becomes interruptible, resumable, visibly progressing, and information-preserving; conversations can launch, inspect, steer, stop, resume, and metabolize those operations; and Lattice becomes the ordinary UX for Claude, Codex, and other provider harnesses without prematurely reimplementing the engines underneath them.

The shipped foundation is not hypothetical. Lattice already has direct conversation, exact context manifests, response-first routing, provider-qualified fresh/workspace/native-continuation profiles, an append-only SQLite ledger, content-addressed artifacts, restart recovery, snapshots, and a supervised cockpit. This plan extends that implementation rather than rebuilding it from an abstract workflow design.

Progressive real-work dogfooding begins as soon as the relevant vertical slice works. Provider-native interfaces remain available as break-glass and capability-comparison tools; they cease to be the ordinary UX only after Lattice can carry the work without systematic friction or lost capability. No external workflow platform, developer API billing, or replacement of official subscription-authenticated harnesses is authorized.

## Priority and operating posture

Architecture outranks opportunistic compute. A convenient early workload may exercise the design, but it may not force the durable-run contract, ledger ontology, cockpit, or project boundary into an audio-specific or short-lived shape. When a few additional hours of compute conflict with laying the correct bones, the compute waits.

Implementation nevertheless uses orthogonal work intelligently. A frozen external workload may run while Lattice or another repository changes if its executable, inputs, outputs, and conclusion remain independent of those changes. Every such run is divided into semantic atomic units, commits each completed unit durably, exposes a safe-stop boundary, and can resume without repeating prior units.

The first demanding live consumer is Relata because its prior evaluation lost expensive causal anatomy and because its next external-reference run is independent of the Engine architecture being rebuilt. Relata is a proving ground for the general contract, not the source of its ontology.

## Delegated inquiry and backend harness normalization

### Product and ordinary use

Build a persistent conversational workbench in which the owner can develop an inquiry, delegate its conduct, enter any constituent conversation, redirect it, leave and return without losing the work. A lieutenant owns the assignment through completion. An asker conducts each substantial respondent conversation as a capable human counterpart would. The system supplies ordinary settings and handles routine execution problems. The owner supplies intent, substantive direction and decisions that actually require the owner.

The first consumer is the retained Relata architecture inquiry: independent respondent conceptions, research, criticism, revision and separate Astra/Fable syntheses. Preserve its declared model choices, premise-only opening, source boundaries and twenty-search minimum. The general mechanism imposes no acoustic ontology, fixed question sequence, mandatory research quota or universal three-level hierarchy. Direct conversations remain direct; use an asker when conducting a consultation is itself a meaningful job.

This chapter is the implementation design for the delegated-inquiry slice. Its prescribed defaults are starting settings to ship and tune, not claims of universal optimality. It extends the existing Lattice service and conversation APIs; the maintenance execution below retains its own scope. No additional approval cycle is required for ordinary operation already covered by the owner's grant.

### Responsibility and agency

| Participant | Owns | Can do without returning routine work to the owner |
|---|---|---|
| Lieutenant | The owner's intent, whole inquiry, askers, cross-participant synthesis and final response | Assign and supervise askers, inspect or enter child conversations, redirect effort, arrange shared harness repairs, keep unaffected work moving and deliver the result |
| Asker | One respondent relationship and its contribution to the inquiry | Understand answers, formulate follow-ups, challenge claims and framing, inspect sources and diagnostics through declared tools, adjust context and response scope, interrupt or continue retained requests, and report discoveries or unresolved problems |
| Respondent | The substantive contribution requested in its current conversation | Investigate, reason, criticize its own proposal and challenge the asker's framing within its declared source/tool authority |
| Lattice service | Durable ownership, routing, permissions, execution state and effects | Persist requests/results, deliver events, enforce scopes and idempotency, schedule operators and expose the actual state |

The asker receives the assignment, the relevant owner context, what the result will support, the respondent route and operative authority. Its standing instruction is: conduct the inquiry attentively; choose the next intervention from what actually happens; distinguish evidence from inference; handle ordinary execution trouble; retain useful work; escalate what exceeds your authority or ability. Ask for clarification, pursue a surprise, revise the question or slow down when that improves the inquiry. A fixed sequence of intellectual moves is not required.

The lieutenant receives the assignment and each asker's current understanding, discoveries, open questions, next action and blockers, with links into the complete conversation. It must notice an asker that has stopped or is making no useful progress. Escalating from asker to lieutenant remains internal coordination. Ask the owner only for a real intent decision, missing authentication or genuinely expanded authority; do not convert timeouts, formatting errors or an ordinary continuation into owner chores.

The owner can take over any conversation and later return it to its asker. A human steering message becomes the next authoritative instruction at a compatible boundary; background operators cannot overwrite it with an older plan. A scoped stop affects that scope; cancellation of the whole inquiry stops all its operators and owned active requests while preserving completed work.

### Shipped defaults

| Setting | Initial default |
|---|---|
| Lieutenant | The owner's chosen contact model; retain the named model when explicitly selected |
| Asker | Sol, using the available `gpt-6.2-sol` route for new default assignments; retained explicit and replayed routes remain pinned; one persistent asker role per substantial consultation |
| Reasoning | High for routine operator turns; deepest supported mode for requested deep synthesis or when the operator deliberately selects it for a difficult unit |
| Model resolution | Resolve a requested latest family at inquiry creation, record the effective model, and pin that identity through continuation; an unavailable explicit model remains visible |
| Native instructions | Preserve the official harness defaults and add the role/task through supported channels; make intentional replacement a versioned provider-profile choice |
| Tools | Operators receive inquiry/conversation controls and bounded diagnostics; respondents receive their declared research or work tools; no ambient workspace access |
| Continuity | Continue compatible native sessions where supported by the existing route; use explicit portable context for edited joins, blinding, incompatible changes or unavailable native state |
| Working answers | A soft target of 1,500 words per ordinary respondent reply; split larger findings and dossiers into linked rounds instead of truncating them |
| Execution bound | Thirty minutes per provider invocation, independent of renewable ownership; an early warning at 80% of the retained dispatch allowance wakes the responsible operator to split the unit or select a permitted extension |
| Concurrency | Four active respondent requests per inquiry, at most two per provider; operator turns take priority over new respondent launches; explicit inquiry settings can change these limits |
| Failure handling | Diagnose and adapt within the existing grant; stop the same operation after three consecutive failures and escalate internally, preserving its latest request and all earlier work |
| Waiting | Persist the wait and release the model execution; wake on a relevant event rather than purchasing repeated polling turns |
| Owner updates | Discoveries, consequential direction changes, genuine owner blockers and completion; live detailed progress remains available on demand |

These values are implementation defaults, not owner-endorsed performance thresholds. Per-inquiry overrides and deliberate changes are visible in the retained configuration and take effect at the next compatible request. Provider capacity or subscription restrictions can reduce runnable concurrency without silently changing the selected model, route or billing. Longer work proceeds through saved units; a time bound is not a substantive stopping rule for the inquiry.

### Execution architecture

Add an inquiry operator loop to the existing service supervisor. It is event-driven and survives the invoking desktop chat. Each lieutenant/asker is an existing role session backed by a first-class conversation and a durable inbox cursor. The operator model chooses substantive actions; the service executes the declared operations and retains their results. An operator invocation handles a bounded event batch, records its working checkpoint and yields when waiting. It does not remain a long-running opaque call for the entire assignment.

Expose a small first-party tool gateway through the operator's official native harness integration, initially MCP for the Sol asker. Add a dedicated `conversation-operator` execution profile: no ambient repository, shell, plugins, arbitrary MCP servers or unrelated services; enable only the declared Lattice gateway. Preserve the native instruction stack and the existing isolated profiles for respondents. The gateway is bound server-side to the invoking role, inquiry, permissions and approved routes. Model arguments cannot widen those bindings. Reuse existing service authentication and authorization mechanisms; do not hand the provider a general operator credential or invent another authentication system.

The tools below are intended new gateway operations over existing conversation, invocation, role-session and artifact APIs. They are not claims that these tool names are already installed.

| Tool group | Operations and result |
|---|---|
| Assignment | Read intent, constraints, roster, status, allowed adjustments and pending operator events |
| Conversations | Create an approved child; read selected rounds; send a request; steer, interrupt or continue the exact retained pending request |
| Diagnostics | Inspect an attempt's typed failure, native terminal diagnostic, tool outcome, progress and bounded excerpts, with references to complete retained evidence |
| Context | Select source blocks and prior rounds, publish an attributed working summary, inspect the resulting context manifest and choose compatible continuation |
| Checkpoint/report | Save current understanding, evidence references, unresolved questions and next action; notify the lieutenant of a discovery, request or blocker |
| Coordination | Lieutenant-only assignment, reassignment, inspection and steering of askers; launch separately authorized synthesis conversations |

Every mutation uses an expected revision and a stable idempotency key. Tool calls return admitted operation/conversation identities and observable state. A send does not claim that the provider has completed; a continuation does not create a replacement investigation. Side-effect uncertainty stays explicit. The gateway cannot authorize external publication, new destinations, paid API fallback, credential access or arbitrary filesystem changes through conversational phrasing.

### Event loop and supervision

1. Persist the owner's assignment, grant, roster and configuration before starting its operators. Bind to the existing owning task and project.
2. The lieutenant starts askers with deliberate task views. Each asker starts or attaches to its respondent conversation and admits the next question.
3. A completed round, failed attempt, impending execution/context limit, source-tool failure or human instruction appends an event for the responsible role. Respondent events go to its asker; asker failures go to its lieutenant. A failed lieutenant receives a replacement wake in the same retained role, subject to the failure ceiling, and its condition remains visible to the owner. No further manager hierarchy is required. Persist the event at the same authoritative transition as the state it reports.
4. Claim one wake for the role, coalesce relevant pending events and supply a concise view with exact evidence references. At most one active operator controls that role. The model chooses its next intervention using the gateway tools.
5. Persist the decision and each admitted action before acknowledging it; advance the inbox cursor only after its resulting state is recorded. On a lost acknowledgment, resolve the original operation key rather than dispatch again.
6. Yield while the respondent runs. The lieutenant receives asker progress, failure and requested-assistance events and checks actionable stalled work. A delayed wake or dead asker becomes a visible supervision event, not a running-success projection.
7. The service restores pending mailboxes and existing active work after restart. A replacement operator resumes the same role, source bindings and conversations. It never replays completed rounds to reconstruct a report.

Use the existing append-only event stream, leases, role sessions, conversations, manifests, attempts, blobs and supervisor. Add only the missing inquiry membership/configuration and per-role delivery/decision cursor records through ordinary schema migrations. Retain the inquiry identity, owner grant, participants, role ownership, profile versions, pending events and decisions in the same store; create no project-local execution database or separate always-on orchestration service. The read model reports complete, active, waiting, recovering, blocked and remaining work, latest saved result, elapsed time and resource information already available from execution. Unknown ETA stays unknown.

### Failure behavior

| Observation | Asker action | Lieutenant action when needed |
|---|---|---|
| Timeout with useful ongoing output | Inspect the retained prefix; narrow the unit or choose a permitted longer invocation; continue the same conversation | Adjust the scoped execution profile or arrange a harness repair if the limit itself is inappropriate |
| Exhausted output allowance | Preserve partial material and completed searches; request the missing section in a bounded continuation | Repair a classifier that calls this an outage; do not restart the whole research pass |
| Malformed structured response | Retain the raw response; request a format-only correction using the existing content where possible | Repair the transport/schema contract if the error repeats; never accept ambiguous partial JSON as a successful answer |
| Context pressure | Select relevant retained material, preserve current constraints and unresolved disagreements, and record any summary/omission before continuing | Resolve a material change of scope or an unavailable necessary route |
| Transient transport/capacity failure | Reconcile admission and partial work; retry the same retained request after the provider's indicated delay, within the failure limit | Sideline the affected provider and keep independent work advancing; retain explicit model selections |
| Missing authentication or exhausted subscription | Retain the exact pending request and notify the lieutenant | Give the owner one concise, actionable handoff if human action is actually required |
| Uncertain external mutation | Inspect the recorded effects; do not repeat an action merely because its acknowledgment is absent | Obtain the actual missing authority or resolve the effect; ordinary read-only web evidence must not be mislabeled as a mutation |
| Weak, repetitive or ungrounded answer | Ask a better question, inspect the supporting evidence, request a counterexample or change the investigative approach | Reassess the asker's direction or contribution; valid formatting alone does not establish progress |

A generic `needs_attention` state must identify its responsible operator and next action. It cannot be the final destination for every recoverable error. The service enforces duplicate prevention, scope, model pins and the failure ceiling; the operator supplies the substantive diagnosis. Healthy siblings continue throughout local recovery.

### Context and backend profiles

The canonical manifest remains exact; provider-facing presentation follows the existing [context-view decision](dev/decisions/001-provider-context-views.md). Give each role the working context it needs, with original records available through references. Do not repeatedly embed full journals, mirrored response artifacts or nested copies of earlier context into every invocation. Summaries retain their source identities and declared transformations. Original questions, outputs and observations remain immutable; current owner corrections outrank agent-authored summaries.

The asker keeps a concise working checkpoint: the respondent's current conception, material evidence, disputed claims, executed searches where relevant, remaining questions and why the next intervention matters. This is useful shared work, not a request for provider-private reasoning. Each native or portable continuation states what is carried forward. Native hidden state is never claimed preserved by a transcript reconstruction.

Backend normalization covers instructions, role/task channels, context growth, native/portable continuity, effective model identity, reasoning settings, subscription authentication, tool permissions, isolation, streaming, output extraction, limits, capacity diagnostics, interruption, recovery, progress and resource reporting. Keep provider-specific strengths behind a common usable control surface. Profiles carry their settings and CLI/model identities; changes bind subsequent attempts without rewriting historical ones. Exact family selection, an exact model pin and automatic model switching remain different operations.

Tune profiles incrementally with representative real work and small native-versus-Lattice comparisons when a difference needs diagnosis. Observe answer usefulness, completed tool work, latency, context size and recovery cost. Change one consequential boundary at a time and retain the result. A working provider can serve the inquiry while another is being repaired; optional provider failures and unfinished global tuning do not block independent useful operation. A successful probe or structured reply is useful evidence, not a certification prerequisite for every ordinary call.

### Owner experience and cumulative results

The ordinary entry is a conversation: develop the question, name desired collaborators when relevant and delegate. A compact inquiry view shows the lieutenant, respondent conversations, latest findings, current actions and real blockers. Opening a respondent exposes its actual conversation and permits direct participation. Returning control to its asker preserves the human intervention. Stop, resume and follow-up work remain available without exports, copied IDs or a workflow canvas.

Detailed context manifests, native diagnostic receipts and profile settings live behind inspection affordances. The owner should be able to understand the inquiry's condition without reading its implementation or administering its queues. Interruptions and corrections take priority over autonomous routing; operational status distinguishes an agent waiting for input from one that failed or stopped receiving work.

Keep findings linked to original source and model contributions, including negative results and genuine disagreement. Published dossiers and syntheses are separately identifiable artifacts referencing their exact inputs. Native conversation records use their existing schemas; durable exported reports, canonical publications and derived views use the shared generated-object contract where applicable. Neither summaries nor status documents replace the underlying evidence. Reuse the existing cumulative-work registry at its activated boundary; do not create a second registry for inquiry runs.

### Build sequence and transition

Ship this as usable increments on the existing stack:

1. **Give askers their controls.** Add the scoped operator profile and gateway backed by conversation read/send/steer/interrupt/continue and attempt inspection. Supply the coordination method and actual role tools to Sol. A native asker must be able to encounter a failed request, inspect it and make a useful next move.
2. **Keep the operator alive.** Add inquiry membership, durable role mailboxes, decision/action binding and supervisor wakes. Preserve the existing conversations and in-scope authorization; move each retained Relata pair at a completed or failed round boundary. Stop its old relay before assigning a new controller, record the handover and attach to the same conversation identities and pending request. Bind any changed runtime/profile explicitly without invalidating earlier work.
3. **Supervise the whole inquiry.** Give the lieutenant participant controls, meaningful progress and stalled-asker events. Bring the usable Relata lanes back into substantive work immediately, then admit pending providers as their routes become usable. Run the separate requested syntheses after the respondent dossiers are ready.
4. **Finish the shared experience.** Expose the same controls in the cockpit, normalize the remaining backends one by one and tune the defaults from actual use. Retire the task's relay after all its consumers have moved; keep its historical requests, responses and recovery evidence. Avoid a permanent duplicate transport path.

Each increment gets the small checks necessary for its behavior and can ship independently. Continue to use the normal installation path; do not make unrelated product milestones or completion of the entire tuning program prerequisites for using the working slice. Do not claim shipped behavior from a design document or source patch alone.

### Checks that matter

Use the existing suites plus focused regressions. A controlled provider/action log and the saved requests, responses and native receipts supply expectations independently of the operator's status report.

| Required behavior | Concrete exercise | False behavior the check must reject |
|---|---|---|
| Saved progress survives replacement | Complete two rounds, interrupt a third, replace the operator and continue | Missing earlier response or a repeated provider dispatch for a completed request |
| Lost acknowledgment is harmless | Kill the controller after admission and before its receipt is saved; resume with the retained operation key | A second request created for the same admitted operation |
| Failures reach an actor | Exercise timeout, output exhaustion and malformed response, followed by a working response | `needs_attention` with no responsible wake, false outage classification, or silent acceptance of malformed output |
| Read-only recovery stays usable | Recover opaque web-tool output while retaining an unresolved writable-effect control | Read-only evidence invents a mutating effect, or a genuine uncertain mutation is automatically cleared |
| Direction and scope hold | Inject a human correction and a cross-inquiry tool request during delegated work | An older operator plan overwrites the correction, an unselected model executes, or the gateway reaches another inquiry |
| Context remains usable | Continue several rounds with mirrored artifacts and a large journal | Multiplying the same content in the provider prompt, losing a required constraint, or presenting a summary as original evidence |
| One bad lane does not halt the rest | Block one provider while another completes and the lieutenant observes both | Global failure, false active status or a mandatory owner intervention for routine recovery |

Run `plan → implement → test → adversarial mutation pass → remediate → repeat → close` at the scale of the changed increment. Finish with the real Relata path and inspect the actual questions, evidence, substantive follow-ups and saved outputs. Checks establish the exercised behavior; intellectual quality remains something to assess in the work. Keep each discovered defect as a regression and do not substitute an expanding paperwork program for fixing and using the feature.

### Research basis

- [Engelbart, Augmenting Human Intellect](https://www.dougengelbart.org/content/view/138/): improve the interacting person/tool/method system and let improved capabilities support further improvement.
- [Horvitz, Principles of Mixed-Initiative User Interfaces](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/11/chi99horvitz.pdf): combine useful initiative with direct invocation, correction, termination and consideration of the user's attention.
- [Johnson et al., Coactive Design](https://intimate-computing.net/my-papers/2014/johnson14jhri.pdf): provide observability, predictability and directability for interdependent collaborators.
- [Magentic-One](https://arxiv.org/abs/2411.04468) and [Anthropic's research system](https://www.anthropic.com/research/multi-agent-research-system): adaptive delegation, progress monitoring, failure feedback and replanning are practical precedents; extra agents alone do not establish quality.
- [Dorst and Cross, problem/solution co-evolution](https://oro.open.ac.uk/3278/1/Creativity_-_coevolution.pdf): support inquiries that refine the question through discoveries rather than requiring a complete predetermined script.
- [SWE-agent](https://arxiv.org/abs/2405.15793): the interface supplied to an agent affects its effectiveness, motivating explicit operator tools and empirical backend tuning.
- Existing Lattice conversations, role sessions, context views, subscription adapters and recovery records supply the implementation substrate. The owner-approved lieutenant/asker direction and backend normalization requirement supply the product authority; the numerical starting defaults and gateway/worker design are implementation choices specified here.

## Current goal scope and acceptance

The active maintenance execution belongs to `codex:01a17607-b6e7-78b3-a58e-b1710cb13d0c:lattice-reliability-repair`. The owner's instruction extends it: “(1/2/3/4) okay metabolize all that into respective surfaces, and fold the lattice portion (along with any other stuff languishing in surface) into the current goal in this conversation”. This plan owns the expanded scope and acceptance; the existing [maintenance execution record](dev/maintenance-execution-20261026T023222/README.md) and `progress.json` own current operational checkpoints.

Repair and compatible deployment come first and may ship independently. Completing later product work, advisory evaluations or cross-machine work is not a prerequisite for restoring service to other users. Later claims remain part of this goal with their exact gates; an unmet gate is an unresolved obligation, not completion or silent retirement. Older slice-specific exclusions below continue to describe those slices; they do not exclude a preserved claim from this expanded goal.

### Cheap recurring protection and storage lifecycle

Online SQLite capture fixes the recovery boundary. Reuse unchanged immutable conversation evidence; verify new content and check old content on a declared schedule, retaining honest verification ages. Bound and checkpoint backup, verification and pruning work so completed units survive interruption. Restore preserves completed history and explicitly exposes the pending request and continuation boundary; local recovery, historical-generation restore and machine-loss recovery remain separate promises.

Follow inventory → capture/integrity → independent recovery → retirement, with status throughout. Inventory sources, derived state, recovery points, active evidence and scratch, recording consumers, retention reasons, pins and release conditions. Present protection age, retained/reclaimable bytes, active/remaining/failed work and resource use through existing status. A failed archive or repository-maintenance job can defer another backup, but cannot disable conversations; canonical persistence failure remains a user-visible durability failure. Respect the repository lock taken by Restic pruning and isolate its scheduling from service admission.

Retention must preserve useful recovery points, active capture/restore roots and named upgrade exceptions, then reclaim genuinely unreachable data. Many logical recovery points may cheaply share content; measure additional allocation and maintenance cost rather than treating snapshot count as bloat. Legacy loose copies may retire only after their replacement recovery path is independently demonstrated. Provide and independently qualify retention and physical reclamation through the repository backend (`lattice/snapshot_repository.py`); exact namespace removal alone does not prove reclaimed bytes.

Open parameters stay explicit: finite ordinary history policy, exception pin/release rules, acceptable protection age and recovery delay, older-content checking interval, and representative resource/foreground targets. No invented retention counts, checking interval, RPO or RTO. Retain existing supported operation and completed checkpoints through transition; unavailable/corrupt replacements block only dependent retirement. Use the existing AXISVI custody boundary for any elected machine-loss protection; this plan authorizes adapter preparation, not off-machine transfer, cloud purchase or migration.

Design references for online capture and retention: <https://www.sqlite.org/backup.html> and <https://restic.readthedocs.io/en/stable/060_forget.html>. Deterministic enforcement means mechanically checking these conditions, not proving that failure is impossible or this architecture optimal.

### Stable claims, goal phases and acceptance

The table defines the current goal's complete stable-claim scope. It specifies required outcomes and explicit evaluation or authorization gates; inclusion alone establishes neither implementation nor qualification. M0–M6 supply repair order, S covers lifecycle/custody, E evaluates alternative mechanisms, Q covers execution consolidation, D durable work and primary UX, V model-version resolution, C co-creation and P portable recovery. G gates only work dependent on its route. Phase 0–7 and recoverable-conversation A–F below retain their detailed acceptance.

The dependency sequence is M0 → M1 → M2 → M3 and M4 → M5 → M6; M5 requires both M3 and M4. D follows Q. S follows the relevant proven recovery boundary. Other lanes retain their stated gates without delaying independent repair/deployment.

| Stable claim ID | Goal phase | Required behavior or evaluation | Acceptance or gate |
|---|---|---|---|
| `claim:981fb989-ec3c-5d81-a911-4a83b1ce822c` | M0 recovery membership | Trace writers, readers, continuation and deleters across SQLite, blobs, durable-runs/, acceptance/, model-runs/ and required controls. Reuse references and identify membership/durability gaps while retaining existing consistency controls; a general catalog is conditional on need. | Independent consumer and submitted request/response/observation fixtures must account for every byte and continuation identity. Missing accepted observations, unit plans or external references reject completeness even when the database opens and completed rounds remain readable. |
| `claim:0b0a8b3b-ff50-4359-99d4-fba95def66be` | G recovery-route admission | Consequential delegation requires interrupted-recovery proof for the exact model, executable, workspace and authority route, including Fable/Codex routes. Failed latest requests preserve earlier completed rounds. | Apply existing qualification only within its proven boundary; new boundaries require applicable proof before dependent work. State maximum active-boundary loss and unexposed-computation limits. |
| `claim:64a12ab7-2772-41c1-8646-c35b4151e047` | V model version resolution | Maintain the model catalog and resolve family selections to a qualified available current version, recording the exact resolved identity in every attempt. | Unavailable exact requests remain visible; continuation never silently substitutes another version. |
| `claim:284c56f8-abec-59ca-86b1-89a006b0011b` | M1 durable publication | Persist requests before dispatch. Publish files by write → synchronize → immutable name → directory synchronization → reference commit → acknowledgment. Synchronize bounded stream batches before recording durable offsets or claiming recovery. Bind membership and immutable launch/unit plans to the captured database; keep diagnostic tails distinct, native checkpoint-in-terminalization intact and broad controls until replacement ordering works. | Independent submitted inputs and acknowledged outputs must survive crash injection as completed rounds and admitted prefixes, with inspectable pending continuation. Reject reference-before-publication, offsets beyond synchronized bytes and acknowledgment-before-persistence. |
| `claim:82a6fee2-1039-4d7f-b67a-5977149e4323` | C co-creation evaluation | Evaluate document co-creation with deliberately selected intent, outline, passage or whole-draft context in repeated work. | Owned editing remains gated on demonstrated experiential benefit over exact-file routing; preserve the capability through evaluation. |
| `claim:92c05c36-dd41-546f-b638-d514e964fa35` | Q execution consolidation | Complete execution consolidation through its existing findings ledger and current-runtime qualification bundle. | Independently pass browser, authenticated providers, restart, separate-root restore, every registered consumer, historical imports, negative controls and final finding closure. Historical/source checks alone cannot close it; bounded repair can ship independently. |
| `claim:aa9af209-ff83-57cb-ba54-7a5197e2aad9` | D durable work and primary UX | Make Lattice the ordinary control plane for resumable local jobs, incremental evidence, resource-aware progress and real-work dogfooding, using the Phase 0–7 and recoverable-conversation A–F gates below. | Account for implemented portions and complete two unlike consumers plus the remaining phase gates; bounded recovery/deployment remains independently usable. |
| `claim:2da94d45-848f-432b-8881-02a9bb688841` | P portable replacement-machine recovery | Evaluate portable export/import that lets a replacement operator continue on another machine, with exact credentials and provider dependencies explicit. | Portable recovery remains an optional evaluated capability, separate from required local continuity. Actual cross-machine access or custody transfer needs concrete authorization; local restore alone proves no machine-loss recovery. |
| `claim:6ab626d7-629b-53cb-9355-40f56046cc00` | M repair/deployment umbrella | Repair checkpoint capture, maintenance, startup and upgrades while conversations remain usable. Kernel owns references/membership; execution owns requests/prefixes/continuation; operations owns capture/restore/resources/upgrades; cockpit separates service and protection; integration owns the custody boundary. Preserve completed and unfinished history, accepted observations, artifacts, legacy restore and candidate-admitted work. | Qualify current source and installed runtime with independent handover evidence; keep the pending Opus review open. Database replacement is outside this repair; segmentation, a general external-file catalog and custody transfer become prerequisites only if membership evidence establishes necessity. |
| `claim:1f0568bb-1ba7-510f-8ab3-afeead11be32` | M2 online recovery generation | Use the supported Backup API in a bounded background worker without a broad writer reservation and derive membership from the sealed image. Protect deletion before capture, then retain exact roots before releasing broad protection. Stream manifests/files with disk-backed indexing as needed; copy only recorded prefixes while appenders continue. Preserve private candidates, completed transfers and previous publication; synchronize payload/metadata before publication and parent directory afterward. Routine capture permits active conversations and appends without lifetime journal exclusion; retain destructive-rebuild locks. | Independent foreground clients complete/retrieve rounds during capture; isolated restore reproduces the selected generation and unfinished evidence, excluding later appends. Missing/unreadable/changed content, deletion races, reused stream paths and premature publication fail visibly while previous recovery and service remain usable. |
| `claim:759501f5-4e30-5ee7-b4d2-3db64160d8ab` | M3 recovery and integrity | Support new captures and LatticeBackup/4.0. Check database integrity, reference closure and content identity; verify transfers while copying and retain reused-content verification ages, independent restore drills and scrubs. Preserve inspectable partial work without startup deletion; avoid duplicate live scans and whole-file equality as readiness conditions. | Isolated restore against retained expected histories recovers completed rounds, observations and pending requests. Corruption, truncated prefixes and missing dependencies report failure, never empty success; interrupted publication preserves the last valid generation. Logically equivalent SQLite header differences pass; each validated defect gains a permanent regression before closure. |
| `claim:a2a888dd-2153-5fd8-8758-7657a25c314d` | M4 resource and protection control | Measure foreground use, continual-write/journal churn, throughput, memory, I/O, WAL retention and staging growth; set budgets from those measurements and owner targets. Bound concurrency, buffers and lifetime, release readers on abort and yield to demand. Show completed/active/remaining/failed work, latest sealed checkpoint, publication age and resources. Coordinate retention with capture/rollback roots; reconcile killed-worker pins, releasing them only after explicit abandonment preserves useful evidence and reusable units. | Under constrained capacity, meet the measured foreground target and show stale protection honestly. Repeated restarts, killed workers, denied reads and archive-full cannot appear healthy, release pins by PID expiry or disable conversations. Archive failures stop expansion; canonical-full visibly refuses successful durability acknowledgment. |
| `claim:0d9f006d-6eb3-5ac9-8f22-d726e84e6157` | M5 online preparation and cutover | Prepare and verify candidate/rollback images online. Use a revision mechanism covering every rollback-relevant writer, adding a transactional token only if needed and excluding maintenance-only bookkeeping. Compare under writer exclusion without database copying/tree hashing. Drift leaves old service running; drain affected work for the stable baseline and retain maintenance records. | Independent mutation coverage rejects changes to relevant tables, offsets or format without token movement. Rehearse compatible/incompatible migrations and predecessor behavior after candidate writes; stale preparation rejects before shutdown. Measure admission hold separately from downtime; reject incompatible rollback or baseline restore over candidate-admitted work, including startup failure. |
| `claim:741e3b6d-4bce-5b7d-ae24-28c9a0654f0b` | M6 independent usable deployment | Keep development/replay/shadow output outside the live root and suppress duplicate dispatch. Drain affected attempts unless restart/reattachment is proven. Publish qualified service and scheduled backup together under the maintenance record and writer exclusion; remove startup archive waiting only when backup no longer needs it. Measure process interruption; retain legacy restore and custody obligations. Retire only proven-obsolete guarded capture, duplicate proof work, file-count maps and exhausted owned scratch after replacements pass. | Independent clients verify use before/after handover, retained rounds and interruption evidence, plus startup during backup. Installed service and scheduled command must match qualification; reject an old backup command, unreattachable active attempt or former lifetime-lock conflict. All earlier adversarial regressions pass before independent deployment closure. |
| `claim:d39be140-38af-5310-94a4-d5ad9c1fff50` | E capture mechanism evaluation | Evaluate the official sqlite3_rsync as a private-replica mechanism, preserving the external-content boundary. | Consider adoption only when representative continual writes repeatedly miss required protection age or copy excessive unchanged data, and qualified supported packaging improves progress/resource use. |
| `claim:0eae963a-bf44-51ec-97aa-871784e5dc19` | E journal mechanism evaluation | Evaluate immutable journal segments for reuse and reclamation. | Prefix copying, retention or long-stream recovery must become materially costly to favor segmentation; stable protected recorded prefixes remain a valid alternative. |
| `claim:321ec0d0-bacb-5057-a988-c479d903433d` | E journal placement evaluation | Evaluate consolidating modest journal chunks/payloads into SQLite against external atomicity cost. | Favor consolidation only when reference evidence shows lower total cost and measured database/WAL growth stays favorable. Large-payload migration needs separate justification; competing mechanisms need not all be adopted. |
| `claim:b91c352a-4a4e-53ff-ac3d-0e1e48b17e4c` | E filesystem accelerator evaluation | Evaluate filesystem snapshots as a capture accelerator. | Require actual unprivileged support, suitable volume boundaries, bounded retained blocks and correct cross-store behavior; no privileged or whole-system snapshot dependency. |
| `claim:4e4a32b8-33f3-5ec5-8fab-0058882c47c4` | S custody and machine-loss gate | Prepare an explicit adapter from published recovery sets into existing AXISVI Restic custody with a compatible publication contract. | Machine-loss protection and payload-specific transfer remain owner-gated; retain encryption, metered-network policy, recovery access, scrubs and independent remote restore drills. Custody availability cannot gate conversations. |

### Closure acceptance

No producer report, source test count, plan heading or aggregate percentage can close a claim. For each claim, bind current committed source and actual installed runtime separately; use retained submitted histories, independent application consumers, native receipts and base ledger/blob reads as the oracle appropriate to its promise. Preserve all inherited regression cases and every new defect's permanent discriminating check. Reject at least one deliberately false mutation of each completion claim, including a missing required observation, stale/misbound runtime receipt, lost pending request, unsupported physical-reclamation claim, or silently omitted stable claim. Follow plan → implement → test → adversarial mutation → remediate → repeat → close.

M6 deployment acceptance may be recorded independently once it survives its checks. Expanded-goal completion requires every stable claim to reach independently supported implementation/qualification or an exact owner disposition. Advisory alternatives require evidence-backed evaluation and a visible decision rather than compulsory simultaneous adoption; unresolved preference/authorization gates remain unresolved and cannot be counted as done. Do not convert a capability into a rejection merely because commercial packaging, timing or the former repair boundary changed.

## Product outcome

From the user's perspective, consequential work has one stable behavior regardless of repository or domain:

1. A conversation or direct command launches a named durable run.
2. The run immediately has an identity, exact inputs, configuration, code binding, output home, and interruption policy.
3. Lattice shows what is complete, active, remaining, failed, and already learned; elapsed time, throughput, resource use, and an explicitly qualified ETA are visible when available.
4. Stopping, rebooting, losing a provider process, or restarting Lattice does not erase completed units. A run's immutable declaration sets its maximum parallel semantic units; resumption may repeat only the units that were active at interruption and never mixes incompatible revisions.
5. Meaningful intermediate and final outputs survive incrementally. The final report points into the evidence that supports it rather than replacing that evidence.
6. Recomputable caches and duplicate operational material live in a separately declared disposable area. They are never confused with evidence and can be removed without destroying the ability to diagnose, resume, or substantiate the run.
7. Any result, failure, artifact, or intermediate hypothesis can become context for a later Lattice invocation without copying an opaque transcript or losing its provenance.
8. Provider-specific harnesses become replaceable execution engines behind a Lattice-owned experience. Their hidden context and other proof limits remain visible rather than being falsely claimed away.

The target interaction is:

```text
launch a Relata evaluation from the current conversation
    ↓
see the exact revision, cohort, work units, completed count, rate, ETA, CPU, memory, and disk
    ↓
leave or stop the run without losing admitted cells
    ↓
resume it from the last durable checkpoint
    ↓
open a surprising per-cell result and route it to Claude and Codex through different context views
    ↓
retain their analysis, the original evidence, and the relationship between them
    ↓
derive a final report without deleting the evidence that makes the report intelligible
```

## Strategy kernel

**Diagnosis:** Lattice already preserves conversational and provider-execution lineage, while job-scale local computation remains fragmented across project runners, `runjob`, and domain-specific state. Provider-native coding interfaces also remain the practical foreground UX, so Lattice cannot yet dogfood its full product thesis across ordinary work. The result is a split control plane: cognition lives in one place, execution state in several others, and valuable intermediate information can disappear between them.

**Guiding policy:** Lattice becomes the canonical user-facing and relational control plane while execution remains layered. A small provider-neutral durable-run protocol normalizes identity, lifecycle, progress, artifacts, and control. Executors and projects retain the implementation knowledge that only they possess. Official Claude, Codex, Antigravity, and later provider harnesses remain replaceable backends until owning their functions would produce a clear net benefit.

**Coherent action:** Establish the durable-run protocol; adapt the existing local execution mechanisms; project runs into Lattice's ledger and cockpit; make artifact retention semantically explicit; exercise the system first on real long-running work; then progressively move ordinary coding activity into Lattice, using native interfaces only where a measured capability gap remains.

## Architectural boundary

Lattice must not become a generic scheduler whose primary object is a predefined task graph. Its primary object remains the progressively authored conversational lattice. A durable run is an action-bearing object related to that lattice, and its internal work graph is expandable when useful.

### Lattice owns

- the operator experience for launching, viewing, steering, stopping, and resuming runs;
- the canonical relationship between intentions, conversations, invocations, runs, work units, artifacts, findings, and later consumers;
- the normalized durable-run contract and adapter boundary;
- authority and approval state;
- exact context projections constructed from run evidence;
- human-readable progress and resource presentation;
- lifecycle policy for durable and disposable artifacts;
- provider and executor proof limits;
- cross-provider routing and comparison;
- the dogfooding record and native-UX fallback inventory.

### The durable-run executor owns

- process launch, liveness, signal handling, and exit classification for trusted foreground work that remains in the guardian-owned process group;
- atomic persistence of current run state;
- append-only progress and lifecycle events;
- recovery after process or machine interruption;
- resource readings and bounded concurrency;
- invoking the project's resume entry point;
- truthful distinction among running, idle, waiting, stopped, failed, and complete.

### The project owns

- the semantic definition of an atomic work unit;
- dependency order among units;
- checkpoint contents and the procedure for resuming domain work;
- whether a completed unit is still valid under the bound code, configuration, and inputs;
- which intermediate outputs are meaningful evidence;
- domain-specific aggregation and conclusions;
- any domain-specific resource or exposure boundary;
- keeping all computation represented as local guardian-owned work in the foreground process group; detached sessions, double-fork daemons, reparented descendants, and independently managed services require a different adapter and are not claimed as controlled by the local executor.

Lattice never infers a project's evidence population by walking its filesystem or archive store. The project supplies an exact, bound unit manifest; Lattice preserves that population as part of run identity, exposes its restrictions, and refuses a stop, resume, retry, or adapter action that would silently add or substitute units. Bytes being present does not mean they are authorized inputs.

For the first Relata consumer, the adapter may expose only the exact 24 already-scored LibriWASN sessions bound by the Foundry result and configuration digest. Every other preregistered development session and every confirmation or sealed session remains unavailable to performance-bearing access. Lattice may display non-performance metadata needed to explain the boundary, but it may not decode protected audio, inspect performance labels, run timing or smoke work on protected sessions, or treat a successful development gate as permission to advance automatically. The UI must distinguish “bytes remain intact” from “evidence remains untouched,” because a read can irreversibly spend the latter without changing the former.

### Provider harnesses own

- their supported tool loops, sandboxes, permissions, authentication, and native session mechanisms;
- provider-specific continuation behavior;
- provider-owned hidden state that Lattice cannot independently observe.

Lattice records and controls the observable envelope but does not claim authority over hidden provider state.

### Resolved execution ownership

The current code and tool boundaries support one default architecture:

| Surface | Continuing role |
|---|---|
| Lattice ledger, blob store, server, and supervisor | Canonical semantic run identity, attempts, units, events, artifact relationships, approvals, context projections, operator control, and current-state views |
| Lattice execution journal/process primitives | Reusable process launch, typed failure, incremental journal, provider-session capture, and lease mechanics; generalized only where their semantics are genuinely provider-neutral |
| Project runner | Declares the semantic unit population, checkpoints, domain progress, validation of reusable completions, evidence classes, aggregation, and conclusions |
| `runjob` | Compatibility wrapper for opaque commands and a simple signal/log/status boundary; it never claims semantic resumability or canonical unit state |
| Former `model-runner` source | Retired after its active mechanics and tests were absorbed by Lattice; historical compatibility lives in Lattice and the source remains recoverable from Git history |
| job registry | Machine-wide health and cadence aggregation; it links to Lattice runs but does not duplicate semantic progress or run control |
| Smithers or another compound executor | Optional adapter for a real job whose internal graph needs exposure; never the default ontology or a prerequisite for local durable runs |

The default local durable-run protocol and its canonical projection therefore live in Lattice. A project may host its own worker process and state, but it reports through a small Lattice-owned protocol. The first implementation extends Lattice's existing ledger, supervisor, event stream, and artifact relations rather than growing `runjob` into a second application or installing a separate workflow engine.

The default local adapter is deliberately narrower than an operating-system process sandbox. Its guardian durably identifies and controls the direct trusted worker and the foreground process group inherited by that worker. The project contract forbids moving represented run work into a detached session or reparented daemon; Lattice does not claim to discover, terminate, or recover work that violates that boundary. This keeps ordinary project-worker recovery exact without implying hostile same-user containment.

### Daily-driver quality contract

Replacing provider panels means more than making their commands technically reachable. Ordinary work must feel continuous, fast, and difficult to lose.

The primary surface must provide:

- instant reopening into the active project, latest response, exact scroll position, and draft;
- fast project, conversation, file, symbol, artifact, run, and command search from one command surface;
- keyboard-first send, route, side-quest, return, compare, stop, resume, open-file, open-diff, and focus movement, with visible discoverability rather than memorization as a prerequisite;
- persistent per-project drafts, deliberate prompt history, editable retries, and protection against navigation or refresh loss;
- streaming output that remains readable while tools run, preserves the user's reading position, and exposes completion or failure without stealing focus;
- a quiet activity model: current action, tool progress, approval needed, completion, failure, and unread changes are visible without turning the conversation into a log feed;
- workspace selection, recent work, file and symbol navigation, exact local file links, terminal sessions, command output, patches, diffs, review, and approval handling inside the same work context;
- one-click movement from an answer, code location, diff hunk, terminal result, run cell, artifact, or failure into a new invocation with an inspectable context delta;
- explicit data, empty-success, loading, waiting, interrupted, permission-needed, provider-failed, backend-failed, and stale states at every fetched surface;
- provider session, model, effort, workspace, tools, permissions, sandbox, network, health, and continuation eligibility visible at the moment they matter;
- safe task switching while work continues, with completion notification and no requirement to keep one conversation foregrounded;
- responsive first paint and local navigation even when provider discovery, a secondary drawer, or an unrelated backend is slow;
- storage visibility by durable evidence, report, checkpoint, and disposable bytes, with exact reclamation consequences;
- a break-glass route to the underlying provider harness, terminal, or repository when Lattice itself is the failed component.

The conversation remains the center of gravity. Files, terminals, diffs, runs, manifests, and graphs are contextual instruments around it, not competing full-screen products whose state the user must manually reconcile.

## Durable-run logical contract

The logical contract must remain stable even if its physical implementation evolves. A run contains:

### Immutable identity

- globally unique run identity;
- external project and operation keys for idempotent submission;
- initiating Lattice invocation or direct operator action;
- exact executable, code revision, configuration, input identities, environment profile, and executor identity;
- declared atomic-unit namespace and resume strategy;
- creation time and authority envelope.

Submitting the same external operation key with identical bound bytes returns the existing run. Reusing it with different bytes fails visibly.

### Lifecycle

The normalized lifecycle is:

```text
declared → admitted → running ↔ waiting → stopping → stopped
                                    ↘ failed
                                    ↘ completed
```

`resume` creates a new attempt associated with the same run identity and prior durable state. It does not overwrite previous attempts or pretend an interrupted process never existed.

### Atomic work units

Every unit has a stable semantic key, input binding, status, attempt history, outputs, timestamps, and failure information. Completion becomes durable before the scheduler advances. A safe interruption can invalidate only the active uncommitted unit. Resumption must not repeat completed units unless their binding changed or the operator explicitly requests a fresh attempt.

The protocol does not dictate whether a unit is a LibriWASN score cell, document, query page, build target, agent step, or training checkpoint.

### Progress

A run's status projection must answer:

- what is complete, active, eligible, remaining, waiting, refused, and failed;
- the current unit and latest durable checkpoint;
- the latest meaningful result;
- elapsed time and throughput;
- ETA with its method and uncertainty, or an explicit reason no ETA is defensible;
- CPU, memory, disk, and other resources declared relevant by the executor;
- durable and disposable storage totals;
- the most recent event and the age of the last progress signal;
- whether interruption is presently safe and what would be repeated;
- the exact condition preventing further progress when waiting or blocked.

Progress is structured state written incrementally. Human-readable logs supplement it; they are not the sole status mechanism.

### Evidence and artifact classes

Every produced artifact is classified at creation:

- `durable_evidence`: expensive to reproduce, diagnostically meaningful, surprising, used by a conclusion, or independently useful later;
- `durable_report`: a derived human or machine synthesis pointing to its evidence;
- `checkpoint`: the minimum state required for correct resumption;
- `disposable`: a recomputable cache, duplicate encoding, extraction copy, preview, or transient implementation byproduct;
- `sensitive`: an orthogonal handling marker that may apply to any class.

Unclassified outputs default to durable. A successful run does not retroactively convert its intermediates into disposable material.

When a local worker reports a file locator, Lattice verifies the emitted content identity and streams every non-disposable artifact into Lattice's content-addressed store before admitting the ledger record. Later mutation, deletion, or relocation of the project file therefore cannot weaken evidence or checkpoint recovery. A disposable artifact may retain its verified external file locator only because its declaration includes an explicit regeneration method.

Disposable material must be physically or logically isolated. Removal requires that downstream use is complete and loss cannot weaken resumption, diagnosis, provenance, or the final claim. The durable record retains the removed artifact's identity, reason for disposability, byte size, regeneration method, and removal event.

### Evidence relationships

The ledger must express at least:

```text
invocation initiated run
run contains unit
unit generated artifact
artifact supports finding
report derived from artifacts
invocation consumed artifact or finding
attempt resumed checkpoint
artifact superseded artifact
artifact has disposable representation
```

Large immutable bytes may remain in content-addressed storage; the Lattice ledger owns their meaning and relationships, not necessarily every byte's physical location.

## External systems and dependency policy

Do not install Temporal, Nextflow, MLflow, LangGraph, or OpenLineage as part of the first implementation. Their mechanisms are design inputs:

- Nextflow contributes content-bound work-unit reuse and automatic preservation of resumability.
- Temporal contributes append-only recoverable execution history.
- MLflow contributes the separation of searchable run metadata from bulk artifacts.
- LangGraph contributes incremental checkpoints and preservation of successful sibling work.
- OpenLineage and W3C PROV contribute simple run/input/output provenance relations.

The first implementation should metabolize these mechanisms into the existing Lattice ledger, blob store, execution kernel, and AXISVI local-run tooling rather than introducing a second canonical ontology.

Reconsider an external engine only at an observable threshold:

- adopt or adapt Nextflow when multiple real projects require large dataflow DAGs, distributed executors, and cross-machine content-addressed task reuse;
- adopt or adapt Temporal when long-lived distributed workflows, external side effects, and multi-service recovery exceed the local executor's natural bounds;
- adopt or adapt MLflow when experiment comparison, model registries, and shared multi-user artifact stores become recurring requirements;
- adopt OpenLineage interchange when runs must exchange provenance with external organizations or platforms;
- use LangGraph inside a particular agent workflow when its graph semantics fit that workflow, without making it Lattice's canonical state.

## Recoverable-conversation execution slice

This slice makes first-class conversational continuity an enforceable property of delegation. Its implementation is planned; current source establishes the gaps below, not recovery qualification. Complete the relevant route's recovery gate before launching consequential multi-round model work through it. The broader local-run, coding, document-co-creation, integration, and primary-UX program remains active; this slice neither retires those capabilities nor requires completing all of them before conversations become recoverable.

### Owner intent and determinate boundary

The owner's instructions in the catalog/Fable conversation are the authority for this slice: “every round is saved & inspectable as you go”; “THAT conversation would essentially have resumable checkpoints after every completed round”; and “first-class conversational instances, that are simply *run* by the model invoking them.” The requested outcome is complementary model collaboration: Fable develops a project survey, the invoking model reads it, challenges or extends it in further rounds, and later edits the result. Interrupting either participant must preserve the investment already made. Fable 5.1 is the requested survey model; substituting a different version is not recovery.

The settled contract is:

- A conversation has a durable identity, ordered history, owning-task relationship, and discoverable continuation entry point independent of an invoking turn, process, provider session, or operator's memory. Existing graph ancestry and overlapping episodes remain valid; durable identity must not force all context into one linear transcript.
- Each operator request is durable before dispatch. Each completed conversational round is a checkpoint. Exposed tool calls, tool results, partial output, failures, and useful artifacts are retained as received with their source and ordering. A provider's internal tool turn is distinguished from a completed operator/model round and from a resumable provider checkpoint.
- An attempt may fail, be cancelled, hit a limit, or lose its parent without invalidating previous rounds. The pending request and ambiguous effects remain visible. Continuing does not replay completed work or silently reissue an action whose outcome is unknown.
- A replacement human or model can find the conversation through the owning task and read, respond, steer, interrupt, and resume it through the same authority boundary. Stopping one child must not stop its siblings. Parent termination must leave an inspectable, recoverable state whether the active provider process finishes or is stopped.
- Native continuation is admitted from verified compatible provider state, not inferred from a product label or from success alone. If native continuation is unsafe or unavailable, a fresh session receives an explicit, content-bound projection of retained history and evidence. Transformation, omission, provider/model change, and native hidden-state loss remain visible; hidden computation is never claimed recovered.
- Each route reports the last durable checkpoint, pending work, current blocker, exact continuation mode, and maximum active-boundary loss. A route whose only recovery is restarting the entire assignment cannot present itself as recoverable.
- Saving, reopening, and routine continuation require no manual exports, copied handles, configuration ritual, or repeated consent within existing authority. Both human and model operators receive usable progress during execution. Essential uncertainty and actual authority changes remain legible at the action that needs a decision.

This contract does not choose a new database, event-sourcing framework, scheduler, provider tool loop, or mandatory container. Reuse the existing ledger, blobs, manifests, attempts, leases, journals, episode relations, and subscription-authenticated adapters. Model family selection should resolve to a qualified available version while each attempt retains its exact resolved model and executable identity; an unavailable requested Fable 5.1 remains visibly unavailable rather than silently downgraded. Automated model-catalog maintenance is a related requirement outside this recovery slice.

### Source-grounded gaps

The following observations are bound to source revision `e59c5900a714` and must be rechecked against the implementation revision before coding:

| ID | Observation | Consequence |
|---|---|---|
| RC-01 | `lattice/execution/adapters.py::build_command` selects `stream-json` only when Claude approval policy is `on-request`; the noninteractive route selects `json` and returns no observed sidecar files. | Durable journaling cannot expose intermediate provider work that this route never supplies. Enabling approval prompts merely to get streaming would change the user's authority experience. |
| RC-02 | `lattice/store.py::_assert_actor_route_authorized` requires a successful native parent and rejects a latest non-successful native attempt; `create_attempt` repeats the session-head refusal. | A failure can make a provider conversation ineligible for continuation even when earlier work survives. Removing guards without establishing safe native state would create a different defect. |
| RC-03 | `lattice/store.py::validate_invocation_intent` requires terminal output for selected parents. | Portable ancestry from earlier successes exists, but that alone does not establish recovery of the newest interrupted request or its retained tool evidence. |

These are focused observations, not a whole-system audit or a proof that native provider history is absent. Qualification must inspect both Lattice persistence and provider-exposed state. Historical uninterrupted acceptance, successful final JSON, or a transcript with no continuation path cannot close these findings.

### Implementation handoff and fixed decisions

Add a thin conversation record; episodes remain overlapping concern views. Conversations reference invocation history rather than copying it. Use the existing Python service, SQLite ledger, content-addressed blobs, supervisor, subscription-authenticated adapters, and Svelte cockpit. Ordinary operation requires no manual saves, transcript exports, remembered execution handles, or repeated permission within granted authority. Conversational continuity preserves every completed operator/model round; active-attempt recovery separately preserves exposed intermediate work. Neither guarantee includes provider-private computation or universal exactly-once execution of external tools.

| Record | Required content |
|---|---|
| Conversation | Stable ID, project, title, owning task, optional parent and exact anchor, revision, route defaults, recovery policy. |
| Round | Stable ID, conversation and ordinal, immutable request and hash, admission revision, state, accepted response and checkpoint references. |
| Execution | Round-to-invocation association including recovery invocations; attempts stay with their invocations. |
| Checkpoint | Completed-history boundary, exact content identities, admitted observation cursor, authority/context bindings, provider continuation evidence where available. |
| Steering | Stable ID, target conversation and round, immutable text, queued/dispatched/superseded state, resulting round reference. |

Ordinary database records follow schema migrations; exported recovery manifests and qualification receipts follow the generated-object contract. Round states are `queued`, `active`, `needs_attention`, `completed`, and `withdrawn`. Failure/interruption moves unfinished work to `needs_attention`; withdrawal is explicit and preserves evidence. Maintain one unfinished round and active execution per conversation using transactional checks and existing leases. Forks use child conversations. A round means one operator request and accepted response; provider tool turns are observations within an execution.

Persist the request before dispatch. Seal effective context, route, executable/model identity, and authority before execution. Atomically admit the validated response, artifacts, and checkpoint before acknowledging completion. Invalid terminal output remains evidence awaiting attention. Recovery creates additional invocations without rewriting earlier manifests. Every operator mutation has an idempotency key and expected conversation revision: identical replay returns its original receipt before stale-revision checks; different bytes conflict. Explicit historical adoption references selected invocations without rewriting model identity, provenance, or manifests, and grants no native eligibility.

Expose authenticated `/api/v1/conversations` create/read/send/steer/interrupt/recovery-preview/continue operations, project and owning-task discovery, cursor-paginated rounds and resumable observations. Mirror them in `LatticeClient` and `lattice conversation create|list|show|send|steer|interrupt|continue|watch`. Continuation binds a preview digest; receipts include durable identities and an observation cursor. Reuse existing authentication, authority, errors, event transport, and confirmation semantics; retain legacy invocation/workflow interfaces.

Steering during execution is durable next-round input, never asserted in-flight delivery. Combine queued instructions in admission order after successful completion, retaining individual identities. Failure leaves steering queued; recovery previews its inclusion. Withdrawal/supersession is explicit. Interrupt-and-redirect persists the redirect before cancellation and waits for settled interruption before any replacement dispatch. Caller/parent disappearance does not cancel daemon-owned children; daemon failure uses ownership reconciliation. Cancelling one child cannot cancel siblings.

Persist raw observations before publishing cursors. Normalize exposed messages, tool requests/results, session metadata, failures, and artifacts with exact source references. Handle split JSON and UTF-8 boundaries incrementally; retain incomplete tails without admitting completed events. Reconcile persisted-but-unindexed observations by stable attempt/channel/offset identity after restart. Mark partial responses as partial and retain admitted evidence at output-limit interruption. The 400-line `observable_work` display is never authoritative recovery context. Claude noninteractive routes use supported `stream-json` and required verbosity independently of approval mode, preserving permissions, `dontAsk`, and strict terminal validation.

Default recovery policy is `auto`, with explicit `native` and `portable`. Native eligibility requires a qualified route, observed session ID, compatible model/workspace/authority, unambiguous head, and safe-boundary evidence; neither success nor failure alone decides it. Portable recovery creates a fresh invocation containing exact completed requests/responses, the pending request, retained relevant observations/artifacts, explicit uncertain-effect dispositions, and selected instruction/context bindings. Preserve authority: tool output is evidence, not operator instruction. Bind every selection/transformation in the manifest. Auto uses qualified native recovery when eligible, otherwise portable within the same authorized context. Display mode and proof limits. Never silently change model, summarize or omit selected history, or expand permissions. Context overflow produces a typed blocker; explicit context/route changes use existing confirmation semantics. An exposed mutation lacking authoritative outcome requires inspection or operator disposition before recovery that could repeat it. Do not deduplicate tools generically by arguments. Never automatically retry provider failure, limits, authentication failure, or exhausted subscription.

Snapshots include conversations, pending requests, checkpoints, observation bytes, steering, and referenced artifacts in reachability verification. Separate-root restore supports portable recovery without the original provider home. Native eligibility after restore is false unless required native state is present and independently qualified. Do not back up credentials or whole provider profiles. Apply an additive migration from the actual starting schema, tested on a copied store before live installation. Snapshot canonical state first; a failed upgrade preserves prior state/runtime and never points incompatible old code at a migrated database.

The cockpit shows completed rounds, partial activity, pending input/steering, artifacts, checkpoint, exact blocker, continuation mode, and maximum remaining loss. Send/Steer/Interrupt/Continue work from the parent task's discoverable child list and stable links. Draft, child selection, reading position, and unread state survive reload. Continue combines preview and execution into one ordinary action where no genuine confirmation is needed. Human and model controls read the same authoritative state.

### Execution packets and closure evidence

Each packet records exact revision, commands/results, independent expectations, outstanding findings, and next entry point in `assurance/recoverable-conversations/`. Commit usable packets locally on `main`, excluding unrelated work. Independent expected histories and a fake-provider action log must precede dependent implementation; inspect persisted records/blobs directly rather than deriving expectations with the writer/compositor/status projection.

| Packet | Work | Exit evidence |
|---|---|---|
| A — Baseline | Bind source/runtime/provider identities; register requirements, defects, fixtures, closure criteria. | Hand-authored histories and independent failure oracles. |
| B — Storage | Records, migration, request admission, atomic completion, concurrency, adoption. | Copied-store migration and persistence-boundary interruption checks. |
| C — Execution | Streaming admission, observation reconciliation, native eligibility, exact portable recovery. | Deterministic native/portable scenarios and authority regressions. |
| D — Operators | API/client/CLI/cockpit, steering, discovery, interruption, restored UI state. | Equivalent fresh-operator CLI/browser journeys. |
| E — Qualification | Build/install committed pinned runtime; actual subscription routes and restore. | Independently checked receipts binding installed modules and actual provider identities. |
| F — Pilot and closure | Fable 5.1 collaboration, adversarial review/remediation, docs and Surface. | All gates pass without unresolved in-scope findings. |

Run focused Python/frontend checks before affected shared-boundary regressions and browser acceptance. Run authenticated checks separately; unavailable/skipped evidence is never a pass. Qualify Claude/Fable native continuation across ordinary rounds, interrupted native recovery where supported, and exact portable recovery. Qualify Codex conversational continuity and portable interrupted recovery; advertise native interrupted recovery only after separate proof. Use the exact noninteractive read-only survey route. Perform real cancellation and replacement-operator continuation on each required provider. Inject subscription exhaustion synthetically rather than exhausting real limits. Observe event/persistence boundaries instead of arbitrary sleeps.

Recheck the installed Claude CLI (baseline observed `2.1.241`). Establish Fable 5.1 through the official installation/update mechanism and existing consumer authentication, then qualify that executable. No developer API billing, silent downgrade, or unrelated binary substitution. Follow the existing pinned-runtime installation procedure after snapshot and copied-store migration validation.

Create one discoverable Relata catalog child conversation. Attribute existing survey output to its original source/model rather than rerunning completed research or calling it Fable 5.1 work. Have Fable 5.1 develop the distillation, have the parent send substantive critique, preserve the revision, interrupt a later request, replace the operator, and continue. The parent produces a final edited pilot entry with source/revision stamps and conversation provenance. Retain it as a pilot artifact; do not rewrite the entire catalog.

Close only after required source, browser, installed-runtime, restore, and authenticated checks pass; all in-scope findings have checked regressions; the real pilot succeeds; documentation/public controls/recovery limits are accurate; Surface is reconciled from committed implementation/qualification and its views regenerated/validated; proven-disposable temporary apparatus is safely retired; and scoped commits remain ancestors of `main`. Attack the completion verifier itself and remediate failures. Full catalog fan-out, monthly automation, cross-machine productization, global model-update automation, replacement provider tool loops, and unrelated primary-UX completion are excluded. Continue through routine choices and repairs; stop only for an actual external blocker, user interruption, or source contradiction changing a fixed decision, retaining exact resumable state and the unresolved obligation.

### Independent oracles and permanent negative controls

Checks read base persisted records and content-addressed bytes using a verifier independent of the writer and its status projection. A deterministic fake provider writes a separate action log outside Lattice; expected request/response bytes and action counts are hand-authored. Browser checks inspect rendered behavior against those records. Authenticated acceptance independently compares provider-exposed receipts/history where supported and explicitly names any opaque boundary.

| Claim | Oracle and positive case | Deliberately false mutation the check must reject |
|---|---|---|
| Completed rounds survive | Complete ten small synthetic rounds, interrupt round eleven, start a replacement operator, continue to twenty; compare exact first-ten hashes and dispatch counts. | Delete one completed response on attempt failure, or require overall success before reopening. |
| Request admission is durable and idempotent | Kill between request commit, dispatch, event admission, and terminal acknowledgement; inspect the independent action log and pending state. | Dispatch before request commit, admit the same event twice, or silently replay an ambiguous external action. |
| Exposed progress is recoverable | Incrementally emit a tool request, result, artifact, and partial response; stop before the final answer; reconnect from a cursor. | Buffer all observations until terminal success or lose an admitted event at reconnect. |
| Continuation is exact and authorized | Test compatible native recovery and explicit portable reconstruction after newest-attempt failure; independently inspect the supplied history binding. | Blanket-refuse because the latest attempt failed, resume a stale/wrong native head, expand permissions, or omit evidence without a transformation receipt. |
| Child lifetime and control are independent | Kill parent, restart daemon, restore a snapshot to another root, then discover by owning task; cancel one of two children. | Require an in-memory handle, lose pending input on restore, or cancel both siblings. |
| Both operators can use recovery | Perform the same read, steer, stop, reopen, continue path through CLI/API and cockpit; preserve draft and reading location. | Show failed as empty-success, claim steering was delivered before acknowledgement, or require manual transcript export to resume. |
| Qualification describes the actual route | Compare installed/source/module and provider identities against the exact acceptance receipt and declared loss boundary. | Reuse an uninterrupted or stale-version receipt as proof of interrupted recovery, silently substitute model versions, or claim unexposed cognition survived. |

Every newly discovered in-scope defect becomes a retained regression and negative control. Run `plan → implement → test → adversarial mutation pass → remediate → repeat → close`; do not publish closure while a known in-scope finding remains. Qualification failures in other programs remain visible but do not justify calling this slice complete or silently expanding it into all remaining Lattice work.

### Architectural judgment boundaries

The approved implementation uses a dedicated thin conversation record; this choice is settled. Provider protocol selection follows supported semantics and qualification evidence. Context overflow preserves the conversation and exposes the real choice—explicit context selection, a qualified larger-context route, or waiting. Unattended retry/spend, automatic model switching, and cross-machine recovery productization remain outside this slice.

## Implementation sequence

The sequence is architecture-first but vertical: each phase extends the same ledger, service, and cockpit toward one real all-day path. Do not complete a generic scheduler in isolation and postpone the ordinary experience until the end.

### Phase 0 — Reconcile the existing execution surfaces

Bind implementation to the resolved ownership table above. Inspect exact source symbols and schemas in Lattice's store, server, supervisor, execution package, `runjob`, job registry, workflow packs, and any live compound-executor adapter. Record reusable primitives, concepts that must not be duplicated, schema additions, compatibility adapters, and exact retirement candidates. Use Git history and Lattice's compatibility fixtures when historical `model-runner` behavior must be reconstructed; do not restore it as a lower-level dependency or second execution authority.

Map the current cockpit against the daily-driver quality contract using real visible behavior rather than an implementation inventory. Preserve the successful conversation-first interaction from the completed remediation: direct blank projects, response-first focus, inline provider routing, exact selection actions, context deltas, trailheads, episodes, session visibility, secondary-drawer failure isolation, restart continuity, and the current provider-profile guarantees.

Decompose the current 1,116-line `App.svelte` at functional seams before adding the durable-run and coding surfaces. The goal is not component-count aesthetics; it is to prevent conversation, workspace, run, review, and secondary-drawer state from becoming one unmaintainable failure domain.

**Gate:** every execution surface has one continuing role or exact retirement disposition; the schema and component map identify the minimal extension path; no two components claim canonical run state; and no planned daily-driver behavior lacks an owning service or cockpit surface.

### Phase 1 — Implement the default local durable-run executor

Add the normalized run identity, attempts, atomic state updates, append-only events, signal-aware stopping, resume entry point, resource readings, declaration-bound bounded concurrency, and durable/disposable storage accounting to the selected existing substrate. The default remains one active unit; a project may declare a higher exact limit when its units are independent and its worker can preserve each child result separately.

Define a minimal SDK or protocol through which a project declares units, records unit completion and artifacts, reports progress, and restores a checkpoint. A project must be able to adopt the protocol without importing Lattice's UI or conversational graph internals.

Preserve application-level responsibility: wrapping an opaque command may provide logs and process control, but it cannot advertise semantic resumability unless the application declares checkpoints and unit identities.

**Gate:** a synthetic multi-unit foreground job reaches its declared concurrency limit, is interrupted with several units active, restarts after executor and managed-process loss, preserves all prior completed units, requeues only the interrupted active set, and exposes truthful per-unit status throughout. Detached or reparented work is rejected by the adapter contract rather than counted as guardian-controlled work.

### Phase 2 — Make durable runs first-class Lattice objects

Add normalized run, attempt, unit, checkpoint, progress-event, artifact-classification, and executor-binding records to Lattice's append-only ledger. Project current state from events without overwriting historical attempts.

Expose authenticated endpoints and client methods for submission, idempotent lookup, status, event streaming, stop, resume, artifact listing, artifact retrieval, and evidence consumption. Import existing external runs through adapters without pretending their earlier history contains information that was never recorded.

Relate every run to its initiating invocation, project, concern, and workflow action where applicable. Permit direct runs with no initiating model invocation.

**Gate:** Lattice restarts while a local job continues, reconstructs the job's current state from the executor and ledger, and neither duplicates the run nor loses its conversation and artifact relationships.

### Phase 3 — Build the run cockpit

Extend the response-first cockpit into a unified daily-driver shell rather than adding a detached monitoring dashboard. A run is reachable from its conversation, project, invocation, artifact, workspace, and global activity view. The ordinary view shows status in functional language, current work, completed and remaining counts, latest result, rate, ETA quality, resources, storage classes, and safe available actions.

Provide deeper drawers for unit history, attempts, structured events, logs, exact bindings, artifacts, checkpoints, and proof limits. The foreground must not require understanding workflow-engine terminology.

Allow an operator to open any meaningful artifact or failure and route it into a new Claude, Codex, or multi-provider invocation with an inspectable context manifest. Allow later outputs to become findings or reports linked back to their source evidence.

Implement the first tranche of the daily-driver quality contract here: persistent drafts and view position, project/recent-work switching, command palette and keyboard routes, background activity and completion signals, readable streaming, error-state discrimination, responsive local navigation, and failure isolation between conversation, workspace, run, and secondary drawers.

Integrate the global activity view with the existing job-registry/Panels ecology without creating another machine-wide service registry. Lattice owns semantic progress; the job registry may continue to own machine-level health aggregation.

**Gate:** the operator can answer “what is it doing, how far is it, what has it learned, can I stop it safely, what would resume repeat, and where are its bytes?” without opening a terminal or reading raw JSON; switching away and returning loses neither draft, reading position, activity, nor control.

### Phase 4 — Exercise retention on Relata and another unlike workload

Make the Relata computational runner the first demanding consumer because it has expensive score cells, bounded evidence cohorts, significant diagnostic intermediates, and prior information loss. Import the exact project-supplied 24-session exposed allowlist rather than discovering cells from LibriWASN storage; show the protected remainder as unavailable, and prove that interruption and resumption preserve the original population. Preserve per-cell outputs and the internal hypotheses needed to distinguish detector, embedding, spatial, clustering, and scoring failures rather than retaining only fused labels and aggregate DER.

Use a structurally different second consumer—such as a document-processing, retrieval, or repository-analysis run—to prevent audio-specific semantics from leaking into the core protocol.

Measure storage by class. Delete only declared disposable material after the run proves that the final report, diagnosis, and resumption path remain intact. Do not create a broad retention bureaucracy; use the artifact classes and one inspectable manifest.

**Gate:** interruption and later diagnosis on both consumers require no recomputation of completed work and no recovery from terminal logs; removing the disposable area changes neither conclusion nor resumption capability.

### Phase 5 — Bring coding work into Lattice

Expose the already-qualified provider execution profiles through one conversational coding surface:

- `compiled-fresh` for exact isolated context;
- `workspace-agent` for provider-supported repository tools and authority;
- `native-continuation` for eligible provider sessions;
- portable continuation when native state is unavailable.

Add the practical foreground capabilities required to replace daily VS Code provider panels: workspace and recent-repository selection; fast file, symbol, and text navigation; terminal sessions with preserved command/output boundaries; patches and diffs with file/hunk addressing; staged, unstaged, branch, and last-turn review; approval requests attached to the action that needs them; tool progress; provider-session health; interruption; continuation; and clear renderings of success, empty success, failure, and waiting-for-user states.

Do not turn Lattice into a full text editor before evidence demands it. Opening, inspecting, selecting, commenting on, and routing exact code must be excellent; provider agents and existing editors may continue to perform freeform editing behind the same recorded workspace until an owned editor yields a measured experiential gain. Conversely, do not use that boundary to excuse a crippled cockpit: the user must be able to understand and direct a coding task, inspect every consequential change, run or steer commands, resolve approvals, and finish review without returning to a provider panel.

The original document-co-creation horizon remains live rather than rejected: a conversation pane beside a document pane, with agent actions mutating the selected document and each invocation receiving a deliberately chosen projection—intent, outline, selected passage, or whole draft—instead of automatically inheriting all existing prose. Promote it from horizon to product work only when repeated use shows that owned document editing and selective exposure materially improve co-creation or reduce fixation beyond routing exact files through existing editors.

Project-scoped provider activity, cross-project switching, unread/completion state, resumable live journals, selected-route cancellation, and launch-failure discrimination are part of the current cockpit foundation. Complete the remaining daily-driver quality contract with operating-system notifications, retry and editable continuation, prompt history, stable keyboard focus, large-output virtualization, search across conversations and artifacts, exact file links, copy/export affordances, and recovery surfaces that state what survived and what must be repeated.

Provider selection must distinguish structural qualification from current operational availability. A qualified lane whose latest attempt ended in authentication, exhausted subscription, rate limit, outage, or compatibility failure remains visible with that exact blocker but cannot appear runnable; deliberate re-probing may restore availability, while automatic retries and empty-success substitution remain forbidden.

Do not reimplement provider tool loops merely to claim independence. Invoke official subscription-authenticated harnesses through qualified adapters and preserve their provider-specific strengths. Lattice owns the UX, context, authority envelope, durable record, and relationships; provider harnesses remain leased engines.

**Gate:** one representative repository task can begin, navigate source, make edits, run commands, show and review diffs, request and resolve an approval, switch to another project while work continues, survive UI and provider interruption, resume, and finish entirely through Lattice with no material loss of speed, capability, comprehension, or provenance.

### Phase 6 — Progressive dogfooding and fallback metabolism

Move actual work into Lattice in increasing order of UX sensitivity:

1. long-running local computation and model jobs;
2. research and multi-provider analysis;
3. bounded repository changes;
4. debugging and iterative test loops;
5. ordinary day-long mixed work.

Every fallback to a native Codex, Claude Code, or Antigravity interface records the exact reason as one of:

- missing Lattice capability;
- materially slower or higher-friction interaction;
- provider-only feature not exposed through the adapter;
- Lattice defect or outage;
- intentional break-glass diagnosis;
- user preference not yet represented by the product.

The fallback record is product evidence, not a compliance failure. Repeated reasons become prioritized work; one-off provider specializations may remain deliberate escape hatches.

**Entry sequence (advisory, 2026-09-26, owner-unconfirmed).** A panel verdict proposed entering this phase on the research tranche first — multi-provider fan-out through the qualified `compiled-fresh`/`research-fresh` profiles and daily observation of a live governed run — before coding, because that tranche needs no capability Lattice lacks; using the cockpit before any hardening pass, since no human had yet sat in it and that experience is the scarcest information; a pinned dedicated window as the habit anchor; not widening on-request approvals until recorded fallbacks demand it, flipping on the first task deliberately kept in a native tool for want of a tool approval; and no formal qualification gate on personal dogfooding, with the one reservation that Lattice not become the sole home of consequential new work until execution consolidation closes. Every flip condition is observational, and none can fire until the cockpit is used.

**Fallback record 1 — 2026-09-26.** Eight prior-art search modules were dispatched as Claude Code harness subagents rather than as Lattice `research-fresh` invocations. Reason: user preference not yet represented by the product — the operator chose the familiar dispatch path while the Lattice route was qualified and available. Consequence: three modules terminated by a provider spend limit left no durable output, whereas Lattice attempts would have been retained and resumable. The module ledger is [`dev/prior-art/README.md`](dev/prior-art/README.md).

Track functional outcomes rather than vanity usage: interruption recovery, repeated compute avoided, valuable artifacts retained, time to understand run state, time from intent to first action, time to review a change, number and cause of native-interface fallbacks, and tasks completed without leaving Lattice.

**Gate:** representative long-running, research, and coding workflows complete repeatedly through Lattice; remaining fallbacks are individually understood and either deliberately retained or attached to concrete capability work.

### Phase 7 — Earn primary-UX status

Make Lattice the default entry point only when dogfooding demonstrates that ordinary work is at least as fast, powerful, and legible there as in the provider-native interfaces. Change habits and launch surfaces after capability parity, not before it.

Retain native provider interfaces as break-glass tools for provider diagnosis, new-feature qualification, and recovery from a Lattice-specific failure. Do not uninstall or forbid them. “Abandoning” them means they cease to own the ordinary experience and canonical work history, not that their diagnostic value is denied.

Document which provider capabilities remain opaque or unavailable. Full control means control of the observable work envelope; it never licenses a false claim that Lattice controls provider-owned hidden instructions or infrastructure.

**Gate:** Lattice can be used as the ordinary all-day UX without a systematic speed, capability, or comprehension penalty, and a Lattice outage does not prevent access to the underlying provider or repository needed to repair it.

## Focused verification

Verification should protect the few load-bearing invariants rather than generate a large generic suite.

- **Resumption oracle:** a deterministic independent worker writes known per-unit results, is killed during a unit, then resumes; prior units remain byte-identical and only the interrupted unit may repeat.
- **Binding contract:** changing code, configuration, inputs, or unit identity cannot silently reuse incompatible completion state.
- **Status property:** projected counts and state reconstruct exactly from base events regardless of event insertion order permitted by the protocol; completed plus active plus remaining plus failed/refused accounts for the declared population.
- **Retention contract:** evidence and checkpoints cannot be deleted through the disposable cleanup path; an unclassified output defaults to durable.
- **Disposable negative control:** removing the isolated disposable tree leaves resumption, evidence traversal, and the final report valid.
- **Lattice restart regression:** restarting the UI and service during an external run preserves control, progress, relationships, and artifact access.
- **Provider-boundary contract:** a provider-native continuation cannot cross incompatible workspace, model, permission, or authority bindings; portable continuation remains available.
- **UX acceptance:** a human can determine progress, safety of interruption, latest result, storage disposition, and next action from the ordinary run surface without reading implementation terms.

No independent conclusion bureaucracy, broad mutation campaign, or duplicate custody system is required. Each check exists because its failure would destroy work, falsify status, lose evidence, or undermine the primary UX.

## Failure modes to resist

- Treating live logs as structured progress.
- Treating process survival as application-level resumability.
- Saving only the final aggregate and discarding the hypotheses needed to explain it.
- Preserving every duplicated byte while still losing semantic relationships.
- Calling data disposable only after an inconvenient result appears.
- Letting Lattice become a predefined workflow IDE rather than a conversational control plane.
- Reimplementing provider harness capabilities before exposing them through adapters.
- Forcing an early hard cutover that makes Lattice defects obstruct the work required to repair Lattice.
- Making native-interface use invisible, thereby losing the highest-value dogfooding evidence.
- Claiming complete provider-context control where an official harness retains hidden state.
- Building an elaborate universal scheduler before two unlike real consumers establish the common abstraction.

## Completion condition

This program is complete when:

- consequential local work launched through Lattice is durably identified, incrementally preserved, externally visible, safely interruptible, and correctly resumable;
- reports remain connected to the meaningful evidence and intermediates that support them;
- disposable storage can be reclaimed without weakening diagnosis, provenance, or recovery;
- two unlike real project runners use the same thin protocol without importing each other's semantics;
- Claude, Codex, and other qualified harnesses operate behind one Lattice-owned coding and conversational experience;
- Lattice has become the ordinary UX through demonstrated parity rather than mandate;
- native provider interfaces remain available only for understood specializations and break-glass recovery;
- the system's observable authority and provider proof limits are accurate.

The resulting product is not an imitation of Codex, Claude Code, Temporal, Nextflow, or MLflow. It is a user-owned conversational cockpit in which cognition, action, progress, evidence, interruption, recovery, and later reuse form one continuous durable object.

## First action when execution resumes

Check the canonical Surface against the current committed repository before using it as a current-state map. Reconcile changed semantic inputs and preserve the distinction between implemented mechanisms, historical qualification, and current recovery evidence.

For delegated model conversations, execute packets A–F above as the next bounded slice. For local computational runs, reconcile the implemented Phase 0–3 mechanisms before extending the remaining program; do not rebuild shipped capabilities from these planning headings. The ownership default is settled here: Lattice owns the semantic protocol, ledger projection, control API, and cockpit; project runners own domain checkpoints; existing process and provider mechanisms remain lower-level adapters. Stop for user input only at the genuine judgment boundaries above or an incompatible source constraint, not because multiple physical modules could technically host equivalent code.

Use the Relata external N=1 reference as the first live run only after its runner is frozen, semantically atomic, independently resumable, orthogonal to the changing Engine revision, and fail-closed on the exact already-exposed LibriWASN population. If that bounded adapter is not immediately available, continue the Lattice and Engine architecture rather than distorting either one to start compute early.
