# Durable-run monetary budgets

Lattice reserves possible charges against a job limit and a shared account limit in the same native SQLite transaction that admits a fresh run attempt. All reservations, corrections, source references and terminal process facts remain in the existing Store and append history. There is no second run ledger or scheduler.

This is a source implementation requiring schema 18. Source tests do not activate an installed release, qualify a paid executor, grant spending or establish provider-side billing limits. The restricted schema-16-to-17 and same-schema-17 installer/rollback paths retain their existing boundaries. Installed schema-18 publication needs its own qualified owner-selected migration and recovery route.

## Amounts and sources

Every amount has a currency code and explicit decimal scale. Python arithmetic and SQLite account limits use exact integers. Public and persisted JSON monetary amounts use canonical decimal strings, including computed totals and negative remaining allowance after a real overrun. Booleans, floats, signs, exponent notation, whitespace, leading zeros and values outside the input int64 range are rejected. For example, the string `1000000` at scale 6 represents one unit of the named currency. Generic accounting neither converts currencies nor derives provider prices.

This string representation follows the precision boundary in [RFC 8785, Appendices D and E](https://www.rfc-editor.org/rfc/rfc8785.html#appendix-D). Lattice's existing canonical JSON cannot preserve arbitrary int64 values as ECMAScript numbers. Two amounts one unit apart above the safe-number boundary must remain distinct after serialization and recovery.

A quote supplies an observed/valid-until Unix-second window, matching executor/currency/scale, and separate compute, storage, controller, egress and other maxima. Each category is explicit; an unavailable maximum is `null`, and prevents binding or launch. An explicit zero is a known zero supplied by the source, never an inferred absence. The generic schema supports scales 0 through 12 and does not interpret credits, subscription quotas, token counts or GPU-hours as currency.

Quote and invoice sources are exact native `lattice:blob/<sha256>` objects. Their URI and digest must agree and the Store verifies the actual bytes before accepting new facts or a fresh launch. `LatticeClient.retain_run_budget_source(project_id, content, source_ref=...)` retains UTF-8 source bytes through the existing authenticated context-block endpoint; its response supplies the CAS reference/digest. Native adapters may retain binary source evidence through the existing BlobStore. Preserve the external locator and observation context with the source rather than inventing a price or deleting the original evidence.

The bound/settled native events retain structured request objects. Existing recovery traversal follows their nested CAS references, preserving old quotes and invoice corrections even after a binding is renewed. It does not need another evidence registry.

## Admission and retained liability

Create an immutable account with an explicit allowance and authority reference, then bind an inactive native run to an account, job limit and fresh quote. A renewal carries the exact previous binding hash; it preserves monetary dimensions and all earlier reservations. Reusing an account identity with different bytes is refused. Binding a previously unpriced run is refused rather than treating its old attempts as free.

A fresh attempt reserves its quoted worst-case exposure only after native idempotent replay recognition. Account and job checks execute under the caller's existing `BEGIN IMMEDIATE` transaction, so competing Store instances cannot each consume the same remaining allowance. A refused reservation rolls back the attempted start and its state changes. An identical accepted attempt replay adds no hold.

Each attempt keeps the maxima from its own reserved quote, including after that quote expires or the run renews its binding. If stored component maxima disagree with that quote, budget reads, fresh admission and new settlements surface a conflict instead of computing exposure from inconsistent data.

A metered executor must set `requires_monetary_budget: true` in its native executor binding. Missing required binding or a non-boolean requirement refuses launch. The existing unbound host-local executor remains supported. Activating a future paid executor requires verification that its resource acquisition and bounded billing lifecycle actually use this admission boundary; a caller flag alone is not provider enforcement.

Stopping, cancellation, failure, orphaning or completion does not settle any monetary category. Process state comes from the native attempt; billing remains separately visible. A settlement requires a terminal attempt, exact retained source bytes, a distinct idempotency key and the prior settlement hash for corrections. It releases only the named category's maximum and records the final charge. Other categories remain held. Budget reads and admission check each recorded charge against the latest accepted settlement for its category, including the correction chain. Replaying accepted facts returns their original result; source unavailability cannot erase an already accepted binding or settlement. A new launch still requires available, current quote evidence.

Actual charges above a quote are retained, including totals above int64. They expose negative remaining allowance and refuse further admission when a limit is exceeded. They are never discarded merely to keep accounting under its cap. Provider-side maximum exposure, delayed invoices, shared-resource reuse, refunds and the derivation of incremental quotes belong to the selected qualified provider adapter and its actual source evidence; this generic boundary is not an invoice-authenticity or external hard-stop oracle.

## Native entry points

| Purpose | Python client | Authenticated API |
|---|---|---|
| Retain text source evidence | `retain_run_budget_source` | Existing `POST /api/v1/context-blocks` |
| Create/replay an account | `create_run_budget_account` | `POST /api/v1/run-budget-accounts` |
| Inspect account exposure | `run_budget_account` | `GET /api/v1/run-budget-accounts/{account_key}` |
| Bind/renew a run quote | `bind_run_budget` | `POST /api/v1/runs/{run_id}/budget` |
| Inspect job/attempt holds | `run_budget` | `GET /api/v1/runs/{run_id}/budget` |
| Settle/correct one category | `settle_run_budget` | `POST /api/v1/run-budget-reservations/{attempt_id}/settlements` |

Requests use additive `RunBudget*` contracts. Existing DurableRunDeclaration/1.0 and /2.0 serialization is unchanged. Account/job inspection reports known charged exposure, pending maxima, unresolved category count and remaining allowance. Job inspection distinguishes quote freshness and unavailable source evidence while retaining the known accounting facts. Every API route inherits the existing operator boundary; a worker's emitted event channel does not grant budget-administration authority.

## Verification and recovery

`tests/test_run_budget.py` exercises exact money and legacy serialization, independent per-job/shared limits, competing native Stores, real supervisor execution/refusal, stale/unavailable prices, terminal holds, corrections, overruns, authenticated APIs, source-byte retention and independently rebound missing-table/missing-source cases. `tests/test_run_budget_migration.py` builds a sealed nonempty schema-17 image under its frozen grammar and checks ordinary native migration, rollback after an injected failure, independent snapshot/restore and newer-schema refusal. Its compatibility constructor is not a qualified historical executable or installed transition.

The independent Backup/5 reader accepts exact schema-16/17 grammar and schema-18 budget tables. Older frozen grammar hashes are preserved. The old withdrawal and schema-16 history checks remain active under the newer runtime; an unsupported future version is still refused. Restore retains native account/binding/reservation identities, invoice-source bytes and unfinished liabilities. Domain accounting tests provide the business-state oracles; generic snapshot consistency does not by itself prove a provider bill is correct.

The migration regression compares two valid schema 18 backups of the same migrated store. The earlier backup preserves the predecessor but cannot recover the budget accepted later. Recovery from the later backup preserves the old rows, the new attempt, the quote and invoice bytes, and the unresolved storage liability. Replaying the invoice returns the original receipt with the same exposure. A service recovery rehearsal must also preserve an accepted write across publication and interruption.

The supervisor-loss regression runs a real local worker, loses its supervisor after the first unit completes, and reconciles the orphan through native startup. Replaying the first attempt returns its original identity. A replacement is refused while the orphan's exposure remains held. After a synthetic compute settlement, the replacement resumes pending work and the orphan's unresolved storage remains held. The test checks native unit-start events for replay of completed work.
