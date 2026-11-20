# M5 — Document co-creation and anchored threads: prior-art results

Module M5 of [SEARCH-PROGRAM.md](SEARCH-PROGRAM.md). Searched 2026-09-26. Bounded, not exhaustive. Local anchor: the Tether clone at `sui/flux/intake/tether/` (upstream `github.com/hartphoenix/tether`, v0.1.3, 22 commits from 2026-08-29 to 2026-09-24, MIT). In the citations below, `tether/` stands for that clone.

## Verdict

The disconfirmation target is hit. Beyond Tether, at least ten shipped open-source tools already offer agent-driven, selection-anchored Markdown review with threads kept outside the document text, and nearly all of them appeared in 2025–2026. First-party vendors now ship the same interaction grammar with an in-app agent: Google Docs with Gemini (rolling out from 2026-07-28), Claude Code artifact comments, Notion agents, and, per secondary sources only, Copilot in Word. The robust-anchoring sub-problem was solved and documented long ago: Brush et al. 2001, W3C Web Annotation 2017, Hypothesis fuzzy anchoring 2013 onward, and Gerrit comment porting. Lattice's horizon components (a pane beside the document, anchored threads with agent replies, comments stored apart from the Markdown, threads that persist across sessions and agents) are all prior art. Three narrow claims survive. First, a human-declared context projection for each invocation (intent, outline, passage, or whole draft), recorded in an immutable manifest. Second, using that projection to control fixation rather than to save tokens. Third, a lineage link from each thread reply to the invocation that produced it. Build posture: **compose**. Put a document-review surface behind an adapter boundary with Tether as the first adapter, keep Lattice as executor and manifest owner, and do not fork Tether or adopt it as a store of record.

## 1. Tether inspection

### (a) Range anchoring and its robustness across edits

Mechanism (sourced from code):

- **What an anchor stores.** An anchor is a W3C-style quote selector plus a position hint and a revision stamp: `{exact, prefix, suffix, projectionStart, projectionEnd, bodyRevision}` (`tether/src/core/annotation-ledger.ts:11-18`). The prefix and suffix are up to 64 code points of rendered text on each side (`annotation-ledger.ts:774-775`). Offsets are UTF-16 positions in a "rendered-text projection," meaning block text joined by `\n` with inline atoms as U+FFFC (`annotation-ledger.ts:712-744`).
- **How resolution works.** Two steps (`annotation-ledger.ts:800-840`):
  - A fast path accepts the stored offsets if the text at those offsets equals `exact` (`:804-818`).
  - Otherwise it scans every exact occurrence of the quote and keeps those whose immediately adjacent prefix and suffix match exactly at the stored length (`:788-797`). One match resolves. Zero or several matches orphan the thread, with reason `quote-not-found` or `ambiguous` (`:829-831`).
  - There is no fuzzy matching and no edit-distance tolerance anywhere in the resolver.
- **Anchors are never updated.** The anchor lives inside the immutable `comment` event (`annotation-ledger.ts:27-35`, SQLite column `anchor_json` at `tether/src/storage/private-store.ts:91-105`). The reader re-resolves every thread from the stored anchor on each document change (`tether/src/web/annotations-ui.ts:209-215, 254-292`). ProseMirror transaction mapping is not used for annotations, and no re-anchor event exists (grep over `src/` for `reanchor|re-anchor|fuzzy|approx`: no hits).
- **Orphans stay usable.** Orphaned threads are listed in a separate group and remain replyable (`annotations-ui.ts:800-866`; `tether/integrations/agents/tether-review/SKILL.md:16`).
- **Agent-created anchors.** These come from a quote rather than a selection. `comment --quote` must match exactly once in the server-side `markdownProjection`, or the caller must disambiguate with `quote-candidates` and a candidate ID bound to the body revision (`tether/src/server/quote-anchor.ts:35-64`, route at `tether/src/server/server.ts:922-932`).

Measured robustness, from a probe of the canonical resolver run with bun against the clone's `src/core/annotation-ledger.ts`; the script is in the session scratchpad, not in the repo:

| Edit class | Result |
|---|---|
| Insert a paragraph far before the anchor (more than 64 code points away) | resolved at the shifted location |
| Edit a word about 20 code points before the quote, shifting position | **orphan (quote-not-found)** |
| Same-length edit near the quote, no shift | resolved (fast path) |
| Typo fix inside the quoted span | **orphan** |
| Edit about 30 code points after the quote, plus a shift | **orphan** |
| Paragraph duplicated elsewhere, plus a shift | **orphan (ambiguous)** |
| Short quote (`the`) after a rewrite that happens to place another `the` at the old offsets | **resolved to the wrong text** |

Findings that matter for composition:

- **Silent mis-anchoring on the fast path.** The fast path accepts a different occurrence of the quote when one happens to occupy the old offsets. Its context is never checked (`annotation-ledger.ts:804-818`). The failure is silent (the thread shows as anchored), it is local (confined to short or common quotes after shifting edits), and it is confirmed by execution. A Lattice projection compiled from such an anchor would feed the model the wrong passage without warning. Any composition should re-verify prefix and suffix itself before trusting an anchor.
- **Brittle across normal revision.** Any change inside the quote, or within 64 code points of it once the position has shifted, orphans the thread. That is correct-but-brittle behavior: it fails safe to "orphan" rather than guessing, which is the stated design intent (`annotation-ledger.ts:799`). But ordinary revision of a commented passage, which is exactly what the review loop produces, detaches its own thread.
- **The agent and the reader resolve anchors differently.** This comes from reading code; it was not executed because the clone has no `node_modules`. The agent-side `document context` (`tether/src/documents/agent-reads.ts:329-338`) reports `located` whenever the quote occurs exactly once, regardless of context, and it ignores the position hint. The reader uses the canonical resolver above. After a shifting edit near a unique quote, the agent is told `located` while the human sees the thread as orphaned. The two text projections are also built separately: remark-based `markdownProjection` on the server (`quote-anchor.ts:12-29`) and ProseMirror-based `renderedTextProjection` in the browser. No test references `markdownProjection` by name (grep over `tests/`).
- **Revision stamps are recorded but unused for resolution.** The anchor carries `bodyRevision`, but resolution ignores it. Revision binding appears elsewhere: acknowledgements record the body revision, and `pending` reports `reviewState: current | changed` (`agent-reads.ts:143-145`).

### (b) The CLI's "read only the relevant comments and document context" contract

- **Documented reading order.** Pending events come first, then an individual thread, then bounded context or an outline, and only then the full body (`tether/docs/reference/cli.md:11-18, 37`; `SKILL.md:10-12`; `tether/docs/contributing/architecture.md:32`).
- **Primitives** (`agent-reads.ts`; command specs at `tether/src/cli/commands.ts:62-90`):
  - `pending` returns review events newer than this consumer's acknowledgement watermark, excluding the actor's own events (`:131-176`, filter at `:141`). Events carry the comment payload, so the anchor's exact text and its prefix/suffix of up to 64 code points each arrive free.
  - `thread` returns messages (`:228-265`). `threads` returns summaries with 160-character excerpts (`:177-227`).
  - `document context <thread>` returns ±300 characters of projected text by default, capped at 10,000 (`:314-342`, radius at `:339`).
  - `document outline` returns headings with line numbers, paginated (`:278-313`).
  - `document diff --from-revision` returns one contiguous changed span, computed by trimming the common prefix and suffix, not a real diff (`:343-376`). It depends on an in-process cache of at most 64 bodies, 32 MiB total, 2 MiB each; restarts clear it, and it falls back to an outline with `revision_unavailable` (`:75-91, 368-375`; `tether/docs/reference/protocol.md:37`).
  - `document read` returns the full body with its `sha256:` revision.
- **Bounds and consistency.** Every read is capped at 2–64 KiB, defaulting to 16 KiB (`agent-reads.ts:41-43`; `protocol.md:29`). Continuations snapshot the annotation sequence and reject the read if the Markdown changed (`protocol.md:31`; `agent-reads.ts:95-109`). Review cursors and continuation tokens are separate kinds of token, and acknowledgement never advances past an event that was omitted from a page (`protocol.md:33`; `cli.md:20`).
- **Writes.** Mutations take an `--operation-id` and return receipts committed in the same SQLite transaction (`cli.md:29`; `protocol.md:47`). Stale writes are rejected via `--expected-thread-sequence` and `--expected-body-revision` (`cli.md:31, 40-43`). The envelope is protocol-v1 JSON, with `not_applied | partially_applied | applied | outcome_unknown` reported for multi-step outcomes (`protocol.md:9-23`).
- **Identity and wake-up.** `actor` is asserted, not authenticated (`cli.md:33`). A comment does not start an agent turn; review is pull-only (`tether/docs/guide/agent-setup.md:29`). The CLI reaches the daemon over local HTTP with a bearer token kept in the private config directory (`tether/src/server/lifecycle.ts:187-189`).

Compared directly with Lattice's manifest selection:

- **Who chooses.** Tether's answer to token scatter (`tether/README.md:11`) is a set of projection primitives that the agent selects under skill guidance ("Prefer `document context`, `outline`, or `diff` over a full read", `SKILL.md:12`). The human does not declare the projection, nothing records which reads fed which reply, and Tether explicitly declines efficiency claims: "Do not claim provider cache hits from Tether behavior alone" (`tether/AGENTS.md:11`; `protocol.md:53`).
- **What each system is for.** Lattice's manifest is an authored, immutable account of what the model saw and what was withheld. Tether's reads are a pull-side budget. Tether is compatible as an input source, because every read returns a `sha256:` body revision that a Lattice manifest can bind exactly. It does not duplicate the manifest.

### (c) The `.tether` export format

- **Shape.** A JSON package: `{format: "tether-review", version: 1, documents: [{name, body, threads: [{comment: {actor, createdAt, anchor, body}, replies: [{actor, createdAt, body}], status: "open"}]}]}` (`tether/src/documents/document-service.ts:43-48, 357-380`).
- **What export drops.** Export includes only threads that are open and not deleted (`document-service.ts:369`). Resolved threads, acknowledgements, receipts, and edit history are left out, and edited bodies are flattened to their current text.
- **What import does.** Import accepts only `status: "open"` threads (`:400`), regenerates every event ID (`:402, 410`), and writes each document as a new file created exclusively, failing if the destination already exists (`tether/src/documents/package-import.ts:48`). Import receipts are keyed by a content fingerprint that ignores the temporary IDs, so a retry skips completed items (`package-import.ts:16-24, 41-42, 56-62`). Limits: 32 MiB per package, 1,000 documents, 10,000 threads per document (`document-service.ts:390-396`).
- **Classification.** `.tether` is a handoff artifact for open work, not a provenance archive. Thread identity and history do not survive a round trip.

### Skill-update handshake (also named by the program)

- **Mechanism.** Setup records the installed path and a SHA-256 of the bundled skill. It refuses to overwrite a differing copy (`tether/src/cli/agent-skills.ts:36-54`). On package update, an untouched copy is replaced. A customized copy is preserved: a proposal file is written, and "Review agent instructions" is surfaced (`:56-87`). The merge path hands the user's agent a prompt, has the agent write a candidate file, and applies it only if the installed and proposed texts still hash to the reviewed `sourceRevision` (`:106-124, 137-163`; `cli.md:74-84`).
- **Lineage.** This is a three-way conffile merge (base hash, local copy, new copy) with conversational approval. Its direct ancestor is dpkg's conffile rule: "If both have changed their version the user is prompted about the problem and must resolve the differences themselves" ([Debian Policy, conffiles](https://www.debian.org/doc/debian-policy/ap-pkg-conffiles.html)).

### Classification of Tether against Lattice's horizon

The horizon, per `DURABLE-WORK-AND-PRIMARY-UX-PLAN.md:326`: a conversation pane beside a document pane; agent actions that mutate the selected document; each invocation receiving a deliberately chosen projection (intent, outline, selected passage, or whole draft).

- **Direct predecessor** for the review loop. Select, comment, agent reply beside the text, resolve, persist across sessions and agents, keep threads apart from the Markdown (`README.md:15-17, 59`). Tether supplies "beside" by putting the agent's terminal next to the reader in cmux or Wave (`README.md:19`), not by an owned conversation pane.
- **Component prior art** for projection. It supplies bounded, revision-stamped read primitives. It lacks human-declared selection for each invocation, any "intent" object, and any record of what was actually sent.
- **False friend** on the word "projection." Tether's purpose is token economy and agent attention. Lattice's stated purpose is selective exposure to reduce fixation, with a truthful record of it.
- **Cross-module seed.** Tether verifies its updates with TUF via `tuf-js` (`tether/package.json`; `tether/src/releases/verified-update.ts`). That is M2 attestation prior art in a shipped local tool.

## 2. Closest prior art

Classes: I = identical, DP = direct predecessor, CP = component prior art, AA = adjacent analogue, E = enabler, FF = false friend.

| Candidate | Class | What it constrains | Source |
|---|---|---|---|
| Tether | DP (review loop); CP (projection) | Local Markdown plus agent CLI plus persistent anchored threads plus resolve lifecycle | §1; [repo](https://github.com/hartphoenix/tether) |
| markdown-claude-review (MagicMicky) | DP | VS Code plus MCP. Quote with about 48 characters of context each side plus the heading trail; a re-anchor cascade graded exact / drifted / stale using Sørensen–Dice trigram similarity (0.62); sidecar at `.review/<path>.review.json`; file-size-dependent context policy (whole file up to 400 lines, else threads plus outline plus `section_context`, each section sent once); open → answered → resolved, stale, with "whoever posts the last message flips the thread to the other side" | [README](https://github.com/MagicMicky/markdown-claude-review) |
| md-review (mustafaakben) | DP | Sidecar `<name>.md.comments.json`; rendered-text quote with prefix/suffix plus line hints and fuzzy location in the source; zero-dependency CLI (`next`, `context`, `reply`, `resolve`, `suggest`, `reopen`); edits that rewrite only the changed block's bytes; orphan status | [README](https://github.com/mustafaakben/md-review) |
| marginalia (gruesomeparty) | DP | Append-only `<doc>.feedback.jsonl` beside the document; anchors of `{block, quote, hash}` with stale flagging "rather than silently pointing at the wrong thing"; 7 MCP tools including a blocking `await_review_done`; "the agent cannot settle its own feedback" (the reviewer confirms or reopens) | [README](https://github.com/gruesomeparty/marginalia) |
| OpenKnowledge (Inkeep) | DP | Local WYSIWYG Markdown IDE, GPL-3.0, about 4.3k stars; comments in `.ok/local/comments/`, never committed; each comment sent to the agent with "the note along with the passage it refers to" via MCP; orphans keep the original quote and can be reattached; resolved after agent action | [comments docs](https://openknowledge.ai/docs/features/comments), [repo](https://github.com/inkeep/open-knowledge) |
| md-redline, claude-review, Imark, markdown-review (jinqishen0725), review-md, docrev | DP / CP | The same loop with other choices. md-redline and Imark store in-band HTML comment markers; claude-review keeps a local database and uses `/cr-review` and `/cr-address`; markdown-review exposes 12 Copilot tools plus MCP with a JSON sidecar; review-md uses a git-tracked `.comments.md` sibling, Obsidian block IDs, and post-commit re-anchoring; docrev is a line-anchor sidecar plus a skill | [md-redline](https://github.com/dejuknow/md-redline), [claude-review](https://github.com/Ch00k/claude-review), [Imark](https://imarkmd.com/imark-skill-claude-code-codex), [markdown-review](https://github.com/jinqishen0725/markdown-review), [review-md](https://github.com/omars-lab/review-md), [docrev #136](https://github.com/kaneko1117/docrev/issues/136) |
| Plannotator | AA | Annotation-to-agent feedback on plans and diffs through a hook on `ExitPlanMode`; one-shot approve/deny cycles, not persistent threads; many agents supported; about 9k stars | [README](https://github.com/backnotprop/plannotator) |
| Google Docs with Gemini comment workflows | AA (cloud, in-app agent) | Synthesize threads, add comments, draft replies, suggest edits from reviewer feedback; changes require the user's review and approval; rollout from 2026-07-28 | [Workspace Updates](https://workspaceupdates.googleblog.com/2026/07/streamline-collaboration-in-google-docs-with-Gemini-powered-comment-workflows.html) |
| Claude Code artifact comments (first-party) | AA | The CLI session watches a published claude.ai page; "Send to Claude" or `@claude` activates a thread; Claude may reply to or resolve only activated threads; behavior follows the permission mode; capped at 60 per hour; Team and Enterprise only; hosted HTML, and the docs do not say whether comments anchor to passages | [docs](https://code.claude.com/docs/en/artifacts) |
| Hypothesis and W3C Web Annotation | CP (anchoring) | TextQuote, TextPosition, and Range selectors plus State. Four-step reattachment (range, then position, then context-first fuzzy, then quote-only fuzzy). The current matcher uses approx-string-match, allows up to min(256, len/2) errors, and weights quote 50, prefix 20, suffix 20, position 2. Unanchored annotations are kept with the quote struck through | [W3C REC 2017-02-23](https://www.w3.org/TR/annotation-model/), [fuzzy anchoring](https://web.hypothes.is/blog/fuzzy-anchoring/), [match-quote.ts](https://github.com/hypothesis/client/blob/main/src/annotator/anchoring/match-quote.ts), [unanchored](https://web.hypothes.is/help/what-are-unanchored-annotations/) |
| Gerrit ported comments; GitHub PR review comments | CP (thread durability across revisions) | Gerrit maps unresolved comments onto newer patch sets and falls back to file-level comments when a position cannot be computed. Ported comments "are not copies"; resolved comments are not ported. GitHub marks a comment outdated when a later commit changes the line | [Gerrit](https://gerrit-review.googlesource.com/Documentation/user-porting-comments.html), [GitHub REST](https://docs.github.com/en/rest/pulls/comments) |
| Peritext / Automerge, Yjs RelativePosition, Patchwork | E / AA | Comments as CRDT marks that do not grow at their boundaries and may overlap; element-ID positions that survive concurrent edits (Yjs returns null once the referenced content can no longer be resolved); Patchwork's AI bots post suggestions on branches and diffs as collaborators | [Peritext](https://www.inkandswitch.com/peritext/), [Yjs](https://docs.yjs.dev/api/relative-positions), [Patchwork 07](https://www.inkandswitch.com/patchwork/notebook/2024-version-control/07/) |
| InkSync (UIST '24); Wordcraft (IUI '22) | CP (interaction and projection research) | InkSync puts executable edits inside the document instead of in chat, with warn, verify, and audit trace. Wordcraft scopes each operation (rewrite selection, rewrite sentence, continuation, elaboration, and more) | [InkSync](https://arxiv.org/abs/2309.15337), [Wordcraft ops](https://github.com/PAIR-code/wordcraft/tree/main/app/core/operations) |

## 3. Lineage

- **Annotation practice:** Marshall, "Annotation: from paper books to the digital library," DL '97 ([ACM](https://dl.acm.org/doi/10.1145/263690.263806)).
- **Robust positioning:** Brush, Bargeron, Gupta, and Cadiz, "Robust Annotation Positioning in Digital Documents," CHI 2001, user expectations for reattachment after edits ([MSR](https://www.microsoft.com/en-us/research/publication/robust-annotation-positioning-in-digital-documents/)). Phelps and Wilensky, "Robust intra-document locations," Computer Networks 33, 2000 ([ScienceDirect](https://www.sciencedirect.com/science/article/pii/S1389128600000438)); the listing resolved, but the mechanism was not fetched.
- **Standardization:** W3C Web Annotation, 2017.
- **Plain-text in-band review:** CriticMarkup, 2013, Weatherhead and Hess, `{== ==}{>> <<}` ([toolkit](https://github.com/CriticMarkup/CriticMarkup-toolkit)).
- **Package-split storage:** OOXML range markers in `document.xml` with comment bodies in the comments part ([CommentRangeStart](https://learn.microsoft.com/en-us/dotnet/api/documentformat.openxml.wordprocessing.commentrangestart?view=openxml-3.0.1)).
- **Machine-authored review:** Gerrit porting and GitHub outdated comments, as the long-lived code-review practice.
- **Suggestion grammar:** Google Docs suggest, accept, and reject ([help](https://support.google.com/docs/answer/6033474?hl=en&co=GENIE.Platform%3DDesktop)).
- **Authorship marking:** iA Writer's Authorship, stored as a footer at the end of the file ([support](https://ia.net/writer/support/editor/authorship)). This is the same in-band-footer shape as Tether's retired `wave-annotations:v1` envelope (`annotation-ledger.ts:6, 399-450`), which Tether now treats as ordinary file content (`cli.md:55`).
- **Human-AI co-writing:** Wordcraft, CoAuthor, and InkSync. On whether a chat pane is even the right shape, Lehmann and Buschek report that conversational UIs pushed users back to "short command-like prompts" while toolbars supported flexible switching ([arXiv 2410.10644](https://arxiv.org/abs/2410.10644)). On fixation, Wadinambiarachchi et al. (CHI 2024) found AI support during ideation produced higher fixation on an initial example ([arXiv 2403.11164](https://arxiv.org/pdf/2403.11164)); that study used images, not prose.

## 4. Comparison matrix

| System | Anchor robustness | Storage separation | Agent access contract | Thread lifecycle | Context projection |
|---|---|---|---|---|---|
| **Lattice horizon** | Unspecified | Required (comments apart from Markdown) | Owned executor over subscription CLIs | Persist across sessions and agents | Human-declared per invocation (intent, outline, passage, or whole), recorded in an immutable manifest |
| **Tether** | Exact quote plus 64-code-point context plus position fast path; no fuzz; orphans are explicit; silent false positive on short quotes (§1a) | Private SQLite per OS user and profile, not in git; `.tether` exports open threads only | CLI, protocol-v1 JSON, bounded pages, operation IDs, stale-write checks, asserted actor, pull-only | comment, reply, edit, delete, resolve, reopen as append-only events; acknowledgement per consumer, independent of resolution; orphans replyable | Agent-pulled primitives (pending, thread, context ±300, outline, single-span diff, full read); revision-stamped; unrecorded |
| **markdown-claude-review** | Quote ±48 plus heading trail; graded exact / drifted / stale via trigram fuzz | Repo-visible JSON sidecar | MCP (5 tools) | open, answered, resolved, stale; turn-taking flip | Automatic size threshold: whole file up to 400 lines, else outline plus section excerpts |
| **md-review** | Rendered quote, prefix/suffix, line hints, fuzzy source location; orphan status | Repo-visible JSON sidecar | Zero-dependency CLI plus direct file reads | draft, submitted, resolved, reopened; batch submit | Comment plus quote plus source lines; `next` loop |
| **marginalia** | Block plus quote plus hash; flags stale rather than relocating | Append-only JSONL beside the document | MCP (7 tools) plus CLI; blocking wait | answered, addressed, confirmed, reopened; reviewer-only closure | State materialized against the current document for each block |
| **OpenKnowledge** | Quote kept on orphan; manual reattach | Local `.ok/local/comments/`, never committed | MCP / CLI; user picks which comments to send | unresolved, resolved by agent, reopen | Note plus referenced passage |
| **Google Docs + Gemini** | Editor-internal ranges | Cloud document model | In-app side panel; the Drive API cannot create comments that Docs renders as anchored ([Drive API](https://developers.google.com/workspace/drive/api/guides/manage-comments)) | resolve, reopen; AI drafts need approval | Not documented |
| **Hypothesis** | Four-step reattachment with weighted fuzzy matching; unanchored bucket | Server-side, apart from the page | REST API | Replies; unanchored threads kept | Not applicable |
| **Gerrit** | Diff-mapped porting with file-level fallback | Server-side, bound to patch sets | REST (plus robot comments, not verified here) | Unresolved threads ported, resolved not | Diff-scoped |
| **Peritext / Yjs** | ID-based; survives concurrent edits | Inside the CRDT | Library | App-defined | Not applicable |

## 5. Claims that do not survive

- **Novel interaction: selection-anchored threads with agent replies beside the text.** Disproved by Tether and the open-source cluster in §2, and by first-party products: Google Docs with Gemini, Claude Code artifacts, and Notion agents, which Notion's help lists as triggerable when "a comment is added to a page" ([help](https://www.notion.com/help/custom-agents)).
- **Distinctive storage: comments apart from the Markdown.** Commonplace, with three established classes: repo-visible sidecars, private stores, and package-split storage. The OOXML comments part predates all of these tools.
- **Distinctive persistence: threads across sessions and agents.** This is Tether's headline ("Quit the session and resume later with a different agent", `README.md:17`), and it holds for every sidecar tool by construction.
- **Novel mechanism: a conversation pane beside a document.** Tether (terminal beside the reader in cmux or Wave), the OpenKnowledge side-by-side view, and Gemini's side panel already do it.
- **Projection primitives as a mechanism.** Passage, outline, and whole-document scopes exist: Tether's context, outline, diff, and full-read reads; markdown-claude-review's threshold policy; Wordcraft's operation scopes; selection-only tools across commercial editors.
- **Robust anchoring as an open problem.** Solved and documented, with user-expectation research dating to 2001.

## 6. Claims that survive, narrowly

- **A declared, recorded projection for each invocation.** The human chooses what the model may see (intent, outline, selected passage, or whole draft). The system records an immutable manifest of what was sent, what was withheld, and at which body revision. No document-review tool found records what each agent reply was based on. Tether declines to make such claims, and markdown-claude-review's policy is automatic and unrecorded. This is Lattice's M1 manifest claim carried over to documents, so it is a conjunction claim, not a new M5 mechanism.
- **Projection as fixation control.** Every tool found justifies narrowing context by token cost or agent attention (`tether/README.md:11`; markdown-claude-review's token table). None frames withholding prose as a co-creation instrument. The claim survives as an unvalidated design hypothesis. The fixation evidence found is adjacent (images, and interface shape) rather than a direct test on prose drafts.
- **Lineage from each thread reply to its invocation.** A reply links to the exact invocation that produced it: route, provider identity, manifest, and receipts. Tether's actor field is asserted text (`cli.md:33`). Claude Code artifacts attribute replies to "Claude, via you" but expose no manifest. No tool was found that makes a reply an addressable node in a provenance graph.
- **Cross-provider routing for each reply over subscription CLIs.** No tool found does this; Plannotator supports many agents but routes each review to one. This is weakly held and belongs to M0/M2, not M5.

## 7. Build posture: adopt vs build vs compose

**Recommendation: compose.** Treat the document-review surface the way the plan treats provider harnesses: a leased engine behind an owned boundary. The plan's own principle is "Lattice owns the UX, context, authority envelope, durable record, and relationships; provider harnesses remain leased engines" (`DURABLE-WORK-AND-PRIMARY-UX-PLAN.md:332`). Concretely:

- **One adapter boundary, Tether first.** Define a single document-review adapter boundary, with Tether as the first adapter, used unmodified through its public CLI.
- **Reads become context blocks.** Lattice compiles projections from Tether reads (`pending`, `thread`, `document context`, `outline`, `read`) as context blocks. Each block binds the returned `sha256:` body revision, and Lattice independently re-verifies each anchor's prefix and suffix before trusting it (the §1a fast-path defect).
- **Writes carry Lattice identity.** Lattice writes replies and saves via `reply --operation-id <lattice-invocation-id>` and `document save --expected-body-revision`. Tether's idempotent receipts then become the provider-side receipt of a Lattice invocation, and each reply becomes traceable to its manifest.
- **Tether's SQLite stays Tether's.** Lattice's ledger stores references and receipts, never a mirrored copy of the threads.
- **Owned document editing stays deferred.** The plan's promotion gate (`DURABLE-WORK-AND-PRIMARY-UX-PLAN.md:326`) governs when it starts.

Why not adopt Tether as the canonical store:

- It is single-maintainer and four weeks old.
- It is macOS-only and centered on cmux.
- Its storage is private and invisible to git.
- Its export is lossy.
- Its anchoring is the most brittle in the peer set.
- It has two anchor resolvers that disagree.

Why not build: every component already exists in maintained open-source form, and the only surviving claims (declared projection, manifest, reply lineage) live on Lattice's side of the boundary anyway.

**Flip conditions:**

- **Flip to build an owned surface** only if both hold. First, the §326 gate fires: repeated use shows that owned editing plus selective exposure materially improve co-creation beyond routing files through existing editors. Second, the needed behavior cannot be reached through any adapter's CLI or MCP contract. Examples: the human must declare the projection at comment time inside the document pane, or threads must survive edits inside the quoted text, and upstream will not accept the change.
- **Flip to deeper adoption, contributing upstream,** if the review loop turns out to be most of Lattice's document use and Tether's upstream accepts graded fuzzy re-anchoring plus a wake or notify hook.
- **Flip to a different adapter** if Tether stalls or its macOS/cmux coupling blocks Lattice's surface. The nearest substitutes: markdown-claude-review for graded re-anchoring, marginalia for append-only feedback with reviewer-confirmed closure, md-review for a repo-visible sidecar with a zero-dependency CLI. The adapter boundary is what keeps this flip cheap. How long a stall should count as abandonment is a threshold for the user to set; it has no evidential default.

## 8. Coverage

**Date:** 2026-09-26.

**Local sources read:**

- Tether: `README.md`, `AGENTS.md`, `docs/reference/cli.md`, `docs/reference/protocol.md`, `docs/contributing/architecture.md`, `docs/guide/agent-setup.md`, `integrations/agents/tether-review/SKILL.md`.
- Tether code: `src/core/annotation-ledger.ts`, `src/server/quote-anchor.ts`, `src/documents/agent-reads.ts`, `src/documents/document-service.ts`, `src/documents/package-import.ts`, `src/storage/private-store.ts` (schema), `src/web/annotations-ui.ts` (anchor sections), `src/cli/agent-skills.ts`, `src/cli/commands.ts`, and targeted greps over `src/` and `tests/`.
- Executed: the anchor-resolver probe via bun.
- Lattice: `README.md` prior-art baseline (lines 665-686) and plan Phase 5.

**Query ledger** (track → result):

- W3C annotation-model fetch → component, confirms the selector model
- `Hypothesis fuzzy anchoring annotations blog`, plus the blog and `match-quote.ts` fetches → component, new mechanism detail
- Brush et al. CHI 2001 → ancestral, confirming
- Phelps & Wilensky 2000 → ancestral; the WWW9 page returned 404, so the mechanism was not compared
- criticmarkup.com → connection refused; resolved via the CriticMarkup-toolkit repo
- `Peritext rich text CRDT comments anchoring Ink & Switch` → enabler
- `Ink & Switch Patchwork … AI bots` → adjacent, new candidate
- `Yjs RelativePosition comments anchoring …` → enabler; also surfaced the Zylos view-snapshot essay ([2026-08-07](https://zylos.ai/research/2026-08-07-view-snapshot-binding-anchoring-feedback/), independent analysis arguing feedback must bind to the version shown) and markdown-viz #33 (a planning issue, not shipped; dropped)
- Drive API comments fetch → component
- `Google Docs suggestion mode …` → component
- `Copilot in Word respond to comments …` → disconfirming, but secondary sources only: the Microsoft Tech Community page body did not render, and the Support and FAQ pages carried no comment content. Treated as an unverified lead ([the-decoder, 2026-04-15](https://the-decoder.com/microsoft-copilot-in-word-can-now-track-changes-and-manage-comments/))
- `Gemini in Google Docs … comment reply …` → disconfirming, verified at primary
- Wordcraft arXiv, then IUI search, then ACM → the ACM full text returned 403; selection scoping was verified via the PAIR repo's operation files, and the data processor was not inspected
- CoAuthor arXiv plus the project site → component
- GitHub REST pulls/comments → component
- `Gerrit ported comments …` plus the porting documentation → component
- `plannotator annotate Claude Code plans inline comments` → disconfirming, new candidate
- `local markdown editor comments threads coding agent CLI reply beside text Claude Code Codex` → disconfirming, five new candidates
- OpenKnowledge repo plus comments docs → disconfirming
- `markdown review tool sidecar comments agent MCP "resolve" threads orphaned quote github 2026` → disconfirming, six new candidates
- `Claude docs comments … claude.ai artifact` → disconfirming, first-party
- `InkSync "Beyond the Chat" …` → research, new candidate
- `LLM co-writing design fixation …` → validation evidence, adjacent only
- `Notion AI agent reply to comments …` → adjacent, partially verified
- Hypothesis orphans → confirming
- CriticMarkup syntax → confirming
- iA Writer Authorship → adjacent (in-band footer)
- Lex.page comments → negative: comments are anchored, but no AI replies in threads were found (Lex comments post, 2023-02-06)
- WordprocessingML comment ranges → component (package-split storage)
- Marshall DL '97 → ancestral
- Debian conffiles → ancestral, for the skill handshake
- **Saturation probe 1:** `agent skill review PDF or HTML document anchored comments … sidecar -markdown`. It found LukasWallrich/agent-skills (HTML report comments kept in a Google Sheet) and the agent-reviews CLI (PR review comments). No new relationship class.
- **Saturation probe 2:** `writing assistant choose what context the AI sees selection outline whole document …`. It found selection-versus-whole scoping in commercial editors. No new relationship class, and no recorded per-invocation projection.

**Saturation.** The two successive probe families added no new relationship class, mechanism, or close candidate. Every component claim was searched independently. Ancestral and failure/validation queries were run. The closest seeds were chained backward (Hypothesis to W3C to Brush) and forward, into the 2026 open-source cluster.

**Dropped or unresolved seeds:**

- deepthread (PyPI page failed to load): generated-not-retrieved, dropped.
- ReviewNB, Overleaf comments, and Fermat: not searched.
- Word track changes: only the comment storage split was verified.
- Gerrit robot comments: named, not verified.
- iA Writer agent integration: not searched.
- Claude Docs: the claude.ai document product whose comment threads summon Claude, visible in this session's connector instructions, was not verified at a public primary source. It is a lead to check in the synthesis pass.

**Weak areas and proof limits:**

- Star counts and versions come from README snapshots as fetched and will drift; M5 rots almost as fast as M0 and M4.
- Tool mechanisms are taken from their own READMEs and docs, not from their code, except Tether's.
- The agent/reader resolver divergence in Tether was established from code, not by execution.
- Google Docs' anchoring internals and the context Gemini reads are undocumented.
