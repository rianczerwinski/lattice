# Cumulative work

This is the operator and agent contract for doing expensive research or agent work once, retaining what was learned, and making later work extend or reuse it. The full procedure is `propose → resolve → adjudicate → reserve or reuse → checkpoint → finish`. A proposal is not authority to start; an active lease is.

The logical lake has two planes. Octopus is the shared material plane: conversations, notes, captures, and semantic retrieval. Lattice is the shared work plane: declared utility, exact coverage receipts, explicit relations to prior work, active ownership, checkpoints, results, negative results, and provenance. Cumulative work joins the two without copying either into a third store.

This mechanism is domain-neutral. It has no REL dependency or schema compatibility layer.

## What it prevents

- Two agents cannot innocently treat the same exact intent as distinct work. An exact intent or caller-supplied stable utility key is a hard candidate that cannot be dismissed as irrelevant or distinct.
- Similarity never silently merges work. Lexical, structured, and semantic retrieval only produce candidates; a reviewer records whether each one satisfies, extends, overlaps, contradicts, is distinct from, or is irrelevant to the proposed utility.
- An empty result cannot hide a dead corpus. Required Octopus retrieval must report complete declared evaluation and full delivery before reservation; an unavailable operator, missing vectors, incomplete page, or malformed contract leaves the proposal visible but unreservable. Intentional semantic top selection and degradations that preserve evaluation remain visible and admissible.
- A review cannot race a new local proposal. Reservation recomputes the transactional registry snapshot and refuses if the candidate set or any candidate generation changed.
- An interrupted operator does not erase completed effort. Checkpoints and terminal records are content-addressed Lattice blocks; waiting work releases its lease but keeps its history, and an expired lease can be claimed by a replacement operator.
- Negative findings are reusable work. A completed `negative-result` is surfaced as a candidate on later proposals just like a positive result.

## First contact for a new agent

Inspect the shared work plane before starting anything expensive:

```text
lattice work status
lattice work list --scope PROJECT_OR_WORKFRAME_REF
lattice work list --query "plain-language utility"
```

If the existing results leave work to do, draft a proposal. Use the stable utility fields to describe what another operator could observe and reuse, independently of the implementation you currently expect to perform.

When `lattice work status --json` advertises `registry_preflight`, pass the draft to `lattice work preflight --request proposal.json --json` before collecting corpus coverage. It ranks the current saved work by the same utility comparison used in proposals, including an already-recorded submission of the same request. Open promising completed results with `lattice work result WORK_ID` and inspect active or waiting work before creating another proposal. A preflight neither searches the corpus nor saves a proposal. An empty or truncated candidate list is only a registry observation. Fresh corpus coverage and reservation still use the ordinary proposal and review procedure when new work remains.

Check `identity_match` and `selection_reason` before interpreting the numerical score. A similarity score can reach 1.0 even when an acceptance criterion differs. Preflight prioritizes an exact intent, then the declared stable key, then similarity. Open the earlier result and compare its evidence with any new criterion before deciding whether work remains.

`lattice work status --json` reports the corpus source types supported by the running backend. Source support does not establish complete coverage or activate mandatory admission for a new scope. Keep the installed-runtime and qualification boundary below; an older backend without material source support cannot accept the descriptor that follows.

When the registry already contains a completed result for the purpose, read it before proposing or refreshing work. See [Open a retained result](#open-a-retained-result) for the installed path from a work item to the source evidence.

```json
{
  "contract_version": "CumulativeWorkProposal/1.0",
  "idempotency_key": "research.agent-coordination.post-2022.v1",
  "title": "Post-2022 agent coordination prior art",
  "objective": "Map mechanisms that prevent duplicate research across cooperating agents and identify the strongest reusable design constraints.",
  "utility": {
    "domain": "agentic research infrastructure",
    "operation": "prior-art synthesis",
    "subjects": ["shared corpus", "work reservation", "utility-level deduplication"],
    "deliverables": ["mechanism map", "surviving design constraints", "source ledger"],
    "scope": ["published or operating systems after 2022"],
    "constraints": ["consumer-subscription research routes", "no duplicate searches"],
    "acceptance_criteria": ["every claim traces to retained evidence", "later work can resume from exact coverage"],
    "freshness": "through 2026-10-27",
    "stable_key": "agent-coordination-prior-art-post-2022"
  },
  "search_queries": [
    "multi-agent shared memory duplicate research reservation",
    "agentic research shared corpus task deduplication post 2022"
  ],
  "scope_refs": ["workframe:agent-coordination", "topic:cumulative-research"],
  "owning_task_ref": "codex:current-task",
  "proposed_by": "codex",
  "corpus": {
    "sources": ["octopus"],
    "required": true,
    "max_results_per_query": 200,
    "max_coverage_age_seconds": 3600
  },
  "metadata": {}
}
```

For a qualified retained-material scope, explicitly include its source descriptor alongside conversation search:

```json
{"sources":["octopus",{"source":"octopus-materials","scopes":["canon"],"producer":"canon-native","kind":"canon-reading-output"}],"required":true,"max_results_per_query":200,"max_coverage_age_seconds":3600}
```

This object is the proposal's `corpus` field. Native material results retain `octopus:material:mver_…` references; conversation results keep `octopus:conversation:…`. They enter the same explicit utility adjudication and reservation, without converting readings into conversations or treating vector similarity as equivalent work. Scope/producer/kind declare which registered corpus is being searched. Missing vectors, incomplete delivery, wrong native spaces and results outside that declaration block admission. Metadata/text-rendition coverage is distinct from whole-original-source coverage; media gaps remain visible.

For registered representations, use a nested `representation` selector on the material source descriptor. For example, `{"source":"octopus-materials","scopes":["private"],"representation":{"producer":"field-populator","kind":"retained-field-verification-record"}}` selects the field records by their owning producer and type. Use this shape when `lattice work status --json` lists `representation` in `material_source_selectors` and `octopus-materials capabilities` reports `library_search.representation_selector: true`. A descriptor takes either this selector or the top-level resource `producer` and `kind`. Coverage refuses a missing or different selection in the retained search response.

`MATERIAL_RENDITION_GAP` means part of the selected corpus had no usable text rendition. Review the returned candidates and coverage counts. Complete the required renditions or select the actual text corpus before reserving the work. A genuinely empty selected corpus can still have complete coverage. When reserving from an earlier receipt, Lattice checks its retained native replies for rendition coverage without refreshing them or issuing searches.

New material collections use the installed `octopus-materials search` route. `MaterialSearchPage/1` evaluates one selected registered population before limiting returned matches; reservation requires complete evaluation, zero omitted hits and the declared native semantic space, recipe and selection. The native service advertises its population, execution and output limits. Existing literal-text and semantic byte/chunk bounds still apply; unavailable coverage refuses instead of returning an empty corpus. Valid retained `MaterialQueryPage/1` observations remain eligible when their old source window was complete. An incomplete first 1,000-source window cannot satisfy the new or old contract, and changing the endpoint alone does not invalidate completed work. Installed runtime delivery and per-proposal operational qualification remain separate from these source contracts.

The material adapter uses the installed `octopus-materials` client, which owns authentication and loopback/response binding. It does not copy credentials, dispatch processors or fall back to conversation-only coverage. Old string-only corpus policies retain their original serialized request identities.

Each coverage collection retains its request before dispatch and each completed response immediately in native Lattice blocks. A killed collector can lose the active query, while a replacement reuses still-fresh completed responses for the same interrupted collection. Explicit refresh after a published receipt starts a fresh collection; publication never makes old evidence younger. A native per-work lock prevents concurrent collectors from repeating the same collection. An unavailable source defers its remaining dependent queries with explicit non-attempt records while independent sources continue; the resulting required coverage remains incomplete.

When `lattice work status --json` advertises `material_partial_discovery`, an exact `VECTOR_INDEX_PENDING` from the installed material client allows independently scoped lexical observations. The combined refusal and each text request and response remain in the work record. The candidates can be opened and reviewed while the proposal reports incomplete coverage. Required semantic coverage still blocks reservation. Resume an interrupted collection with the original proposal. After the vectors are available, refresh the published receipt to check the newly available coverage.

### Carry forward a search for a follow-up task

When `lattice work status --json` advertises `coverage_reuse_from_work`, a new proposal can name one saved coverage receipt in `reuse_coverage`. Read the earlier work with `lattice work show WORK_ID --json` and copy its `work_id` and `coverage.sha256` into that field:

```json
{"reuse_coverage":{"work_id":"WORK_ID","coverage_sha256":"SAVED_COVERAGE_SHA256"}}
```

Declare the follow-up's own purpose, queries, libraries and freshness as usual. Lattice opens the named active receipt even if its owner has since refreshed. It carries forward complete, still-fresh conversation searches whose requests and endpoint match. Changed, disputed and expired observations are collected again. Material searches use their ordinary access-checked route. The new work keeps the original observation dates and names the exact earlier receipt and observations in `coverage_receipt.borrowed_from`. Lattice still ranks the current registry and requires a separate decision about whether prior work satisfies the new utility. If a cited receipt, response or request is disputed before reservation, refresh with `reuse_completed` to retain the remaining eligible evidence.

Save the complete proposal as `proposal.json`, then resolve it:

```text
lattice work propose --request proposal.json --json
```

The response gives `work_id`, `revision`, `coverage.sha256`, and `coverage_receipt.candidates`. Read each candidate far enough to judge utility. Create one disposition for every exact `candidate_ref`:

```json
{
  "contract_version": "CumulativeWorkReservation/1.0",
  "expected_revision": 2,
  "expected_coverage_sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
  "owner_ref": "codex:current-task",
  "lease_seconds": 900,
  "dispositions": [
    {
      "candidate_ref": "work:work_0123456789abcdef0123456789abcdef01234567",
      "relation": "extends",
      "basis": "The retained work maps storage and retrieval, but does not specify collision-safe reservation or resumption semantics.",
      "remaining_utility": "Specify and falsify reservation, lease, checkpoint, and reuse transitions."
    },
    {
      "candidate_ref": "octopus:conversation:example-id",
      "relation": "distinct",
      "basis": "The conversation concerns content deduplication rather than deduplicating the utility of agent work.",
      "remaining_utility": null
    }
  ]
}
```

Reserve atomically:

```text
lattice work reserve WORK_ID --request reservation.json --json
```

The result is one of:

- `reserved`: this proposal owns a live lease and work may start;
- `reused`: retained completed work already satisfies the utility, so no new lease exists;
- `joined`: equivalent work is already underway, so this proposal points to it and no duplicate lease exists;
- `blocked`: at least one candidate was left as an unresolved overlap; refine the relation or remaining utility and submit a new exact review.

## Work while retaining useful boundaries

Checkpoint at natural atomic boundaries, not at arbitrary token or time intervals. The checkpoint needs enough state for a replacement operator to continue without rerunning completed units.

```json
{
  "expected_revision": 3,
  "lease_id": "worklease_0123456789abcdef",
  "summary": "The systems corpus and terminology map are complete.",
  "content": "Exact queries, included systems, exclusions, unresolved mechanisms, and the next comparison are retained here.",
  "completed": ["terminology-map", "systems-corpus"],
  "remaining": ["mechanism-comparison", "adversarial-pass"],
  "failed": [],
  "renew_lease_seconds": 900
}
```

```text
lattice work checkpoint WORK_ID --request checkpoint.json --json
```

If the operator must stop, release the lease while preserving the work:

```json
{
  "expected_revision": 4,
  "lease_id": "worklease_0123456789abcdef",
  "reason": "The parent task is pausing; resume from the retained checkpoint."
}
```

```text
lattice work wait WORK_ID --request wait.json --json
```

A replacement claims waiting work or a work item whose prior lease has expired:

```json
{
  "expected_revision": 5,
  "owner_ref": "codex:replacement-task",
  "reason": "Continuing from the latest retained checkpoint after parent termination.",
  "lease_seconds": 900
}
```

```text
lattice work claim WORK_ID --request claim.json --json
```

Finish with a reusable result. `result_kind` is `result`, `negative-result`, or `failure`; `outcome` is `completed`, `failed`, or `abandoned`.

```json
{
  "expected_revision": 6,
  "lease_id": "worklease_89abcdef01234567",
  "outcome": "completed",
  "result_kind": "negative-result",
  "summary": "No system in the declared corpus supplies atomic utility-level reservation across a shared semantic corpus.",
  "content": "The retained record names the search space, exact queries, evaluated candidates, exclusion grounds, proof limits, and the surviving design gap.",
  "evidence_refs": ["lattice:block/example", "octopus:conversation/example"],
  "reusable_queries": ["agent task semantic deduplication lease", "shared research corpus reservation"]
}
```

```text
lattice work finish WORK_ID --request result.json --json
```

## Relations mean utility, not textual similarity

| Relation | Operational meaning | Reservation consequence |
|---|---|---|
| `satisfies` | The candidate already supplies the declared observable utility. | Reuse or join it; do not create a second lease. |
| `extends` | The candidate supplies a proper subset and the review names the remaining utility. | New work may be reserved. |
| `overlaps` | Some utility is shared, but the remaining boundary is not yet explicit. | Reservation is blocked. |
| `contradicts` | The new work tests or develops a materially incompatible claim. | New work may be reserved and the contradiction remains in the graph. |
| `distinct` | Similar language or subject matter does not produce the same observable utility. | New work may be reserved. |
| `irrelevant` | The candidate entered through high-recall retrieval but is outside the actual utility boundary. | New work may be reserved; no semantic graph edge is asserted. |

An exact intent or matching `stable_key` accepts `satisfies` or `overlaps`. A failed predecessor also accepts `extends` with explicit remaining utility. Open its retained checkpoint and failure record, then propose a follow-up and review that exact predecessor revision. The follow-up gets its own lease and the failure stays inspectable. Use `wait` and `claim` for a recoverable interruption in an existing unit.

To test a materially incompatible claim, declare the changed question or acceptance criterion as distinct utility before reserving the follow-up. The `contradicts` review then retains the earlier work's exact revision and the reason for the disagreement.

## Failure and recovery behavior

`propose` persists the intent before calling Octopus. A crash after intent admission leaves a visible proposal with no coverage; rerunning the same idempotent proposal resumes coverage rather than creating another work identity. A failed Octopus request becomes an incomplete receipt with its cause, never an empty successful search.

For a repaired query protocol, use `lattice work refresh WORK_ID --request REPAIR.json --json` when the running status advertises `coverage_reuse_complete`. Set `expected_revision` to the current work revision and `reuse_completed` to `true` in that request. The repair keeps the declared queries and scope. It preserves complete observations whose generated requests still match and collects legs whose requests changed or whose previous evidence was incomplete, disputed or expired. Reused observations keep their original collection time. The ordinary refresh collects all declared queries.

When `lattice work status --json` reports `coverage_requires_active_evidence: true`, a search observation disputed during collection prevents publication of that receipt. A receipt or direct evidence block disputed before reservation leaves the work proposed. When status also reports `coverage_requires_active_search_requests: true`, the same checks apply to the original search request behind each observation. New receipts expose separately journaled requests in `search_request_blocks`. For earlier receipts the registry reads any request block identities from the retained responses before entering the writer transaction. A historical response that contains the request directly remains governed by its own evidence status. Refresh with `reuse_completed` to keep compatible active observations and collect the affected legs.

If the installed status reports `coverage_dispute: true`, use `lattice work dispute-coverage WORK_ID --request DISPUTE.json --json` to record an operator's reason for challenging a search fact cited by a proposed work item. Obtain the current `revision` and `coverage.sha256` from `lattice work show WORK_ID --json` and supply them as `expected_revision` and `expected_coverage_sha256`. Supply `block_id`, `block_sha256` and `reason`. The receipt's `search_request_blocks` gives request identities. For a response use the matching `lattice:block/` source's ID and digest. The operation preserves the original receipt and search bytes, marks the current coverage incomplete, and records the dispute in the work timeline. The returned revision can be refreshed with `reuse_completed: true` to repeat the affected search while retaining eligible observations. If the response is lost, inspect the work before trying the same request again.

Each declared query requests both lexical and conversation-semantic retrieval with verified assurance, explicit semantic `top: 200`, and one response at `limit: 1000, offset: 0`. Admission requires schemaVersion 2 with `evaluation.contractVersion: 1`, `evaluation.complete: true`, `evaluation.selectionBounded: true` and `evaluation.pageComplete: true`, agreeing delivery counters, both retrieval legs and no unresolved completeness-affecting issue. Missing or malformed evaluation contracts fail closed. Legacy top-level and leg `complete` fields retain their exhaustive-membership meaning; a false legacy value caused solely by evidenced semantic top truncation does not invalidate complete declared evaluation. Missing vectors, unavailable services, lexical caps, dirty projections, generation mismatch and source failures still block complete coverage. An issue that explicitly affects evaluation completeness blocks reservation even if its legacy membership flag is clear or its reason is semantic top truncation. An explicit evaluation flag must be a boolean. This rule also applies to retained coverage for a proposal awaiting reservation. Exact responses, issue evidence and dated source assurance remain retained without freshening their observation dates.

`max_results_per_query` is the proposal's admission cap on the delivered lexical/semantic union, independent of semantic top 200 and transport limit 1000. Its value remains in the intent, retained search exchange and coverage policy. If the union exceeds that cap, all delivered candidates remain visible but reservation is refused; refine the query or explicitly raise the proposal cap up to 1000. If the union exceeds the single-response limit, refine the query. Each delivered conversation response must identify distinct conversations. When different queries return the same conversation, Lattice retains one candidate with all matching queries. Lattice never joins pages from separate requests because Octopus does not promise a stable snapshot across them. The aggregate registry-plus-all-queries population must also fit 1000 dispositions; exceeding that bound retains all candidates and refuses reservation.

Coverage `CumulativeWorkCoverage/3.0` binds this evaluation policy and the oldest collection boundary separately from publication time. Earlier receipts remain readable but require refresh before reservation. Bounded semantic discovery cannot establish universal relevance, archive-wide absence or current remote absence. Nonblocking source-coverage unknowns remain visible with their original evidence; required retrieval assurance is never inferred from query publication time.

Conversation coverage allows 120 seconds per Octopus request. Material coverage allows 225 seconds for the installed Octopus client and five additional seconds for the subprocess. That interval covers the current Octopus allowance of 210 seconds for query-vector preparation, catalogue reads and local transport. A proposal's HTTP deadline includes each declared source for each query, plus time for registry work. A refresh uses the saved roster on the service and the client's wait is bounded by the largest allowed roster. Neither adapter retries a failed query automatically. Inspect retained coverage and its failure cause before refreshing.

Every state transition mints a new immutable generated-object artifact and points back to its predecessor. The stable `work_id` identifies the continuing work; `current_artifact_id` identifies its current generation. Lattice's append-only event chain selects that generation, and the ordinary snapshot closure includes every artifact and context block. No separate registry file, database, or cleanup daemon exists.

`lattice work show WORK_ID --json` is the complete inspection surface: current state, exact coverage receipt, lease status, latest checkpoint, result, and generation timeline. `lattice work status` names expired leases. A writer with an expired or mismatched lease is refused; `claim` is the recovery path.

The unavoidable cross-service proof limit is explicit: Lattice can transact against its own registry snapshot, while Octopus supplies a complete query receipt rather than participating in the same SQLite transaction. Coverage therefore has a finite maximum age, and reservation refuses after that age. The receipt preserves the exact Octopus responses used for the decision.

## Open a retained result

Start with a short phrase from the work's purpose or its registered scope. The query matches terms in the title, objective and intent. Broaden the phrase or try the scope if the list is empty. Inspect `truncated` before treating the returned list as all matches.

```text
lattice work list --query 'distinctive purpose terms' --state completed --json
lattice work result WORK_ID --json
```

If `lattice work --help` lists `result`, this command opens the digest-bound original result and reports each resolved work revision. It follows a single reviewed work target and checks its saved generation. A joined target may still be active or may have finished unsuccessfully. Multiple reviewed candidates and references owned by another source are returned for inspection. A completed `negative-result` is usable evidence within the bounds it states. A failure records what happened and can inform a continuation.

With an older installed CLI, open `lattice work show WORK_ID --json`. When the work owns a result, find the `generated_object.sources` entry whose ref is `lattice:block/` followed by `result_block_id` and pass its SHA-256 to `lattice blob SHA256`. A completed item may instead have `resolution.mode` set to `reuse` and an empty result block. Follow its saved `candidate_refs`. Match any completed work target's revision, artifact and result block against the corresponding `coverage_receipt.candidates` entry before opening its bytes. Unavailable or mismatched evidence remains unresolved.

For an `octopus:material:VERSION` citation, `work result` includes the scope and digest from its original coverage when available. With an older CLI, find that binding in the original coverage receipt. If the result cites material added later, check its retained evidence declaration. Open the exact version with `octopus-materials show VERSION --scope SCOPE` and `octopus-materials open VERSION --scope SCOPE --output NEW_FILE`, using a currently authorized scope. Compare the bytes with the saved digest when one was recorded. The material reader checks current access. These reads require no new proposal, reservation or coverage query.

### Find completed research from an exact source

When the installed `lattice work status --json` reports `material_result_evidence`, start from a version you can open through Octopus. Run `lattice work evidence VERSION --json`, then `lattice work result WORK_ID --json` for a promising hit. The lookup verifies completed result publications and matches exact material citations. A search candidate that the result never cited is excluded. Utility reuse records resolve to their original publication, so an accepted result is listed once. A saved negative result can also cite a source.

Continue with `--after NEXT_AFTER` and the same version until `next_after` is null. The page limit counts completed results examined, so a page with no citations can still have more results to check. Read errors fail the page visibly. A citation outside its original coverage is labelled `not-in-original-coverage`. Recheck current access and any original digest in Octopus before relying on evidence. This lookup answers which completed results cite the source. Use proposal preflight to assess whether a saved result satisfies a new purpose.

## Deliberately invalid fixture

This review is invalid because it omits a candidate from the bound coverage receipt:

```json
{
  "contract_version": "CumulativeWorkReservation/1.0",
  "expected_revision": 2,
  "expected_coverage_sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
  "owner_ref": "codex:current-task",
  "lease_seconds": 900,
  "dispositions": []
}
```

When the receipt contains candidates, reservation must fail with `candidate review must cover the exact receipt`. If it does not, the admission boundary is broken.

## HTTP and Python surfaces

The authenticated HTTP API is rooted at `/api/v1/work`:

| Method | Path | Meaning |
|---|---|---|
| `POST` | `/proposals` | Persist intent and gather coverage. |
| `GET` | `/` | List or filter current work generations. |
| `GET` | `/status` | Count states and identify expired leases. |
| `GET` | `/{work_id}` | Inspect current state, coverage, and timeline. |
| `POST` | `/{work_id}/refresh` | Replace stale or incomplete coverage with a new immutable receipt. |
| `POST` | `/{work_id}/reserve` | Bind exact candidate dispositions and reserve, reuse, join, or block. |
| `POST` | `/{work_id}/claim` | Recover waiting or lease-expired work. |
| `POST` | `/{work_id}/renew` | Extend a live lease. |
| `POST` | `/{work_id}/checkpoint` | Retain an incremental resumption boundary. |
| `POST` | `/{work_id}/wait` | Release ownership without discarding work. |
| `POST` | `/{work_id}/finish` | Publish a terminal reusable record. |

`LatticeClient` exposes `work_propose`, `work_list`, `work_status`, `work_get`, and `work_action` over the same authenticated service boundary. The strict request models live in `lattice.cumulative_work_contracts`.

## Verification

The focused assurance suite includes deliberately false coverage, identity, race, lease, restart, immutability, and snapshot-closure mutations:

```text
./.venv/bin/pytest -q tests/test_cumulative_work.py
```

The source test proves the implementation boundary. An installed upgrade and installed CLI/API canary are still required before claiming that the running service exposes it.
