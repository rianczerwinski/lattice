# Cumulative work

This is the operator and agent contract for doing expensive research or agent work once, retaining what was learned, and making later work extend or reuse it. The full procedure is `propose → resolve → adjudicate → reserve or reuse → checkpoint → finish`. A proposal is not authority to start; an active lease is.

The logical lake has two planes. Octopus is the shared material plane: conversations, notes, captures, and semantic retrieval. Lattice is the shared work plane: declared utility, exact coverage receipts, explicit relations to prior work, active ownership, checkpoints, results, negative results, and provenance. Cumulative work joins the two without copying either into a third store.

This mechanism is domain-neutral. It has no REL dependency or schema compatibility layer.

## What it prevents

- Two agents cannot innocently treat the same exact intent as distinct work. An exact intent or caller-supplied stable utility key is a hard candidate that cannot be dismissed as irrelevant or distinct.
- Similarity never silently merges work. Lexical, structured, and semantic retrieval only produce candidates; a reviewer records whether each one satisfies, extends, overlaps, contradicts, is distinct from, or is irrelevant to the proposed utility.
- An empty result cannot hide a dead corpus. Required Octopus retrieval must report complete success before reservation; an unavailable, degraded, truncated, or malformed leg leaves the proposal visible but unreservable.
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

Then author a proposal. Use the stable utility fields to describe what another operator could observe and reuse, not the implementation you currently expect to perform.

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

Save that as `proposal.json`, then resolve it:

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

An exact intent or matching `stable_key` may not be marked `distinct` or `irrelevant`. Change the proposal if its declared utility is wrong; do not defeat deduplication through the review vocabulary.

## Failure and recovery behavior

`propose` persists the intent before calling Octopus. A crash after intent admission leaves a visible proposal with no coverage; rerunning the same idempotent proposal resumes coverage rather than creating another work identity. A failed Octopus request becomes an incomplete receipt with its cause, never an empty successful search.

The corpus leg validates Octopus's complete response envelope rather than trusting a success label. A completeness-preserving degradation remains usable, while an incomplete leg, malformed response, or page that returns fewer conversations than the query matched blocks reservation. Refine an over-broad query or raise `max_results_per_query`; a result-window cutoff is never silent prior-work coverage.

Every state transition mints a new immutable generated-object artifact and points back to its predecessor. The stable `work_id` identifies the continuing work; `current_artifact_id` identifies its current generation. Lattice's append-only event chain selects that generation, and the ordinary snapshot closure includes every artifact and context block. No separate registry file, database, or cleanup daemon exists.

`lattice work show WORK_ID --json` is the complete inspection surface: current state, exact coverage receipt, lease status, latest checkpoint, result, and generation timeline. `lattice work status` names expired leases. A writer with an expired or mismatched lease is refused; `claim` is the recovery path.

The unavoidable cross-service proof limit is explicit: Lattice can transact against its own registry snapshot, while Octopus supplies a complete query receipt rather than participating in the same SQLite transaction. Coverage therefore has a finite maximum age, and reservation refuses after that age. The receipt preserves the exact Octopus responses used for the decision.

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
