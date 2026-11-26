# Lattice operations

The installed service runtime is `0.3.1-6197f51c1a59-2d7eb2f7fe9d`. These instructions describe the source interfaces, including repairs awaiting final paired deployment. The scheduled backup retains its prior pinned components; full-size backup, restore and resource qualification remain separate from service readiness.

## Install or upgrade

Run the installer from a clean committed checkout using its source virtual environment. For first setup, supply the intended scheduled wrapper, its storage helper and a valid `BackupOperator/1.0` configuration as absolute paths:

```bash
./.venv/bin/python ops/install.py --scheduled-wrapper "$SCHEDULED_WRAPPER" --scheduled-storage "$SCHEDULED_STORAGE" --backup-operator-config "$BACKUP_OPERATOR_CONFIG"
```

After an installation has a valid committed scheduled-backup generation, ordinary upgrades reuse that generation's exact wrapper, storage helper and configuration:

```bash
./.venv/bin/python ops/install.py
```

The installer also preserves the service's configured `AXISVI_ROOT` when no explicit replacement is supplied. Moving or exporting verified source does not select a different workspace. An explicit `AXISVI_ROOT` environment value takes precedence; source ancestry remains the fallback for a first installation or an older service without that setting. A malformed declared root refuses instead of silently selecting the current directory.

To replace those settings, supply all three flags together. A partial replacement refuses. An older installation without the committed settings needs the explicit first-setup inputs; it cannot infer them from development files. The wrapper, storage helper and configuration are explicit deployment inputs; later upgrades reuse the installed copies, rather than selecting replacements from the checkout.

To prepare an isolated runtime candidate on Linux or macOS, use the candidate-only entry from the selected clean, committed source checkout:

```bash
./.venv/bin/python -B -m ops.runtime_candidate --versions-root "$CANDIDATE_VERSIONS"
```

`CANDIDATE_VERSIONS` must be an absolute directory outside the source checkout. [`runtime_candidate.py`](runtime_candidate.py) runs the ordinary resumable source-assurance gate and `install_runtime` package/manifest producer. It creates the native candidate layout, including `.venv/` and canonical `runtime.json`, or verifies an existing exact candidate. It changes no service selector, canonical data, backup configuration, maintenance hold or scheduler. The command has no skip-assurance option. Dependency assembly retains the ordinary builder's package-manager behavior; this is not an offline wheel-adoption command. A failed build retains the existing builder's failure behavior and does not claim completed candidate work.

An extracted archive with uncommitted runtime patches is not a committed release source and cannot claim its base Git revision. Bind the complete intended source in a clean committed checkout before using this entry; do not handwrite a manifest for a previously built wheel environment. Candidate creation is separate from [retained migration rehearsal](#install-or-upgrade) through `ops.installer_rehearsal`. Rehearsal success does not authorize live migration. The default publication path uses launchd. Linux source-service adoption uses the explicit interface below and requires its own installed qualification.

### Linux source-service adoption

`ops/install.py --linux-deployment /absolute/deployment.json` selects the native Linux service-only adoption path. This is an explicit first transition from an existing source/venv user service, not a general managed-Linux upgrade or backup-scheduler installer. The ordinary source-assurance and candidate builder still run; no manifest or assurance bypass is provided. Source tests are not evidence of live cloud readiness.

The configuration object requires exactly `data_root`, `axisvi_root`, `log_root`, `unit`, `source_root`, `source_python`, `source_unit_sha256` and integer `port`. Paths must be absolute literal Linux tokens without whitespace, substitution characters or parent traversal; the port must agree with the native Outport resolver. `unit` names one regular, simple, control-group-killed user service without drop-ins. The source-unit SHA-256 pins the reviewed predecessor definition. Initial capture independently checks the running process command, interpreter, working directory, loopback/data-root environment and original package bytes. It does not manufacture `runtime.json` for that predecessor.

The supported schema-16/17 restricted transaction retains its original-history comparison, writer fences, migration grant, startup checks and refusal to restore over newly accepted work. The source predecessor has no managed admission identity: coordinated quiet callers and the final active-work/writer refusal remain required. The backend preserves exact prior service bytes, mode, enablement and CLI/selectors in native `maintenance.json`; `/3` records distinguish this source predecessor from older paired and preserved-backup contracts. A candidate definition is retained before replacement. Unknown changed unit bytes or enablement refuse before reload or signaling. Backup schedulers and D-owned recovery mechanisms are untouched; no off-host protection is implied.

After interruption, use the exact retained command, including `--linux-deployment PATH --recover`, from the retained source/interpreter. Configuration or installer-control changes refuse recovery rather than silently adopting new inputs. The old source and venv must remain intact through acceptance and rollback. The recorded source-only identity becomes a real managed candidate only after the native installer successfully publishes it. Further managed-Linux upgrades require a separately supported predecessor path; rerunning source adoption refuses an already managed selector.

[`installer_linux.py`](installer_linux.py) integrates these controls into the existing maintenance transaction. [`systemd_service.py`](systemd_service.py) owns machine-readable systemd observation and bounded lifecycle operations. The backend has no database migration, backup or parallel recovery ledger of its own. Exercise the focused contracts with `./.venv/bin/python -B -m pytest -q tests/test_installer_linux.py`; native Linux publication and actual cloud-history qualification remain separate gates.

`--publication-mode service-only-preserve-backup` updates an existing service while preserving the exact backup components, plist and loaded state. It requires the supported same-schema-17 route and a recoverable prior installation; ordinary paired delivery remains the default. Startup first establishes the exact held endpoint, releases the owned maintenance hold, then requires full readiness. Failed publication restores and independently reconciles the local database identity before releasing recovery. The maintenance record retains the exact native `--recover` command and control-module hashes; keep that checkout and interpreter available until the operation finishes, or reconstruct the recorded revision before recovery. Older readers refuse this mode's record rather than interpreting it as paired publication.

Ordinary backup, status, cancellation and default recovery settings follow the backup plist’s pinned runtime, independently of the selected service runtime. Status and protection checks use that backup runtime’s operator and verifier. Explicit `--runtime` still selects exactly that runtime. Missing or mismatched installed bindings refuse instead of silently switching to the service’s configuration. The general upgrade path binds this selection before backup dispatch and uses it throughout result validation.

`--preparation-limits PATH` accepts a JSON object with finite positive limits. Omitted fields keep the source defaults. `seconds` is the cooperative preparation deadline; `spool_bytes` limits temporary evidence storage; `row_bytes` limits a serialized row or bounded evidence document; `files` and `qualified_entries` limit file and qualification-entry counts. `watch_files` remains a compatibility field, not a per-file watch allocation. These installer controls are separate from scheduled backup limits. Recovery uses retained preparation settings and refuses a conflicting explicit replacement. They do not establish a hard total process-memory or disk limit, or interrupt every blocking OS call; source defaults are not production budgets.

[`install.py`](install.py) checks release inputs at one unchanged Git revision, runs source assurance, and builds a non-editable versioned environment. Unrelated documentation and assurance journals do not block installation. The candidate interpreter validates the operator configuration and packaged independent verifier before admissions are held or services stopped. The configuration must name the canonical data root, require a volume reservation and place its control directory on the same volume.

The installer selects its own source package before importing Lattice, including when invoked by absolute script path through an environment with an editable installation. A previously loaded package from another checkout refuses before installation begins. This keeps release checks and maintenance code on the selected source rather than a concurrently edited development tree.

Source pytest assurance retains completed setup/call/teardown outcomes in `.pytest_cache/lattice-source/`, bound to the release-input tree, Python/package environment and command settings. Every attempt collects the full unchanged test roster; a restart reuses completed outcomes and retries failures or interrupted tests. Collection drift and missing outcome evidence refuse completion. Explicit skips remain counted separately, as in the ordinary source gate; they do not establish unavailable behavior. `summary.json` exposes completed, remaining, reused and skipped counts while per-attempt journals retain outcomes. These are local verification caches, not release or installed-readiness attestations. Changed verification inputs select a separate cache; unrelated journal commits can reuse compatible source checks. Web checks/build/tests retain their ordinary commands.

Native repository checks require a real Restic executable from `PATH` or the absolute `LATTICE_QUALIFICATION_RESTIC` path. `LATTICE_QUALIFICATION_RESTIC_SHA256` optionally pins that explicit executable; a mismatch, invalid explicit path or missing native dependency refuses rather than skipping or falling back. Source-check cache binding includes the selected executable's resolved path and SHA-256, so replacing it at the same path cannot reuse earlier outcomes. A missing dependency is recorded as absent and the tests requiring it fail; unrelated deterministic checks can still retain their outcomes. No Homebrew path is assumed on Linux, and a source resolver does not install or qualify the host's executable.

Historical recovery checks select the portable helper generation on Linux and the retained predecessor on macOS. The portable contract also runs in a fresh interpreter on both platforms, keeping standalone import caches separate. `LATTICE_TEST_REGISTRATION_ENTRY` can name an explicit absolute helper entry; its complete adjacent code roster and entry bytes are bound into source-assurance reuse. Missing or oversized helper rosters refuse. New historical operations use [the portable source generation](historical_custody/portable/README.md); existing operations keep their exact retained source bindings. Default pytest fixtures are disposable after successful assertions, and collection creates no historical test directories. Explicit standalone evidence runs retain their named evidence route.

Source-check descendants carry canonical checkout ancestry through `LATTICE_SOURCE_CHECK_ROOTS`. Re-entering the same checkout, including through a path alias or a different verification binding, refuses before cache creation or process launch. Independent fixture checkouts remain supported. Orchestration tests replace the actual `run_pytest` helper when source execution is outside their claim; replacing the installer's ordinary command runner does not intercept that helper.

The source-check launcher prepends its selected checkout to the child process's `PYTHONPATH`, preserving inherited entries afterward. Direct Python script descendants therefore resolve project packages from that checkout before an unrelated editable installation. The checkout and effective import-path fingerprint belong to the outcome-cache binding, including when a caller supplies its own binding. Older unbound outcomes remain diagnostic evidence and cannot grant reuse under this protocol. This is a process-local setting, not a change to the user's environment. Children that deliberately replace their environment or use isolated Python mode must bind their source explicitly; this is not an import sandbox.

Failed phases retain their assertion traceback and captured output immediately, before teardown or the complete suite finishes. These partial diagnostic records grant no completion or reuse; they preserve the failure when the process stops during teardown or a later test.

Native pytest subtest reports are retained as child outcomes within the parent's call, with separate passed/failed/skipped totals in `summary.json.subtests`. A parent becomes reusable only after its actual setup, single call and teardown complete and no child fails. Unknown extra parent-call reports, missing phases and malformed child markers refuse completion. Older journals without child markers keep their original interpretation; extra untyped calls cannot be retrospectively assumed to be successful subtests.

Use `./.venv/bin/python -m ops.source_verification status "$CHECK_HOME"` to inspect a source-check home. It reconciles the last summary with the kernel ownership lock, so a killed test process reports interrupted instead of leaving a stale running claim. The owning installer job retains its separate runjob/native maintenance status.

Each source-check attempt records its command and exact fixture location before dispatch. Pytest receives a fresh short system temporary directory outside Git worktrees, so synthetic packages do not inherit checkout ignore rules or appear to import a development checkout. Failed pytest executions copy fixture evidence into their check bank and retain original paths; the copy receipt distinguishes success from copy failure and makes no native-resumption claim. Interrupted originals remain discoverable through their launch receipt. Passed fixture data is declared disposable and removed only after complete source coverage is admitted. Earlier fixture homes remain readable in place. Bytecode remains recomputable.

The installer copies the wrapper, storage helper and configuration into a private candidate-owned `scheduled-backup/` generation. `scheduled-backup.json` commits that generation only after validation. The backup plist pins its interpreter and exact component paths; later checkout edits or selector changes cannot retarget it. Missing, changed or invalid inputs refuse handover. An interrupted unpublished generation remains diagnostic evidence, and publication recovery restores the exact prior plist and loaded state.

Where the installed service supports maintenance, the installer records an admission hold, drains existing execution work and freezes new execution admissions before rollback capture and qualification. Reads remain available during preparation. `lattice maintenance` inspects the hold; `lattice maintenance --request FILE` submits an exact identity- and revision-bound `MaintenanceTransition/1.0` request. Drain requests survive a lost response and are reconciled by identity. Older installed binaries without the endpoint require quiet callers and still face the final active-work and writer checks; this first-upgrade limitation is not an automatic drain.

The source owner context `ops.install.maintenance_lock()` yields its held file descriptor. A maintenance worker can inherit that descriptor through `pass_fds`; the same native lock then remains held until the last inherited descriptor closes, including after the parent context ends or the parent dies. Callers that do not inherit it release ownership at context exit. The lock path remains in place, and its recorded PID is diagnostic rather than ownership authority.

For the general route, the installer verifies a rollback snapshot and rehearses candidate migration on a retained independent restored copy before shutdown. Before restore, its native candidate Python proves the imported module paths and target schema. Candidate Python launches use isolated mode, preserving installed virtual-environment packages while ignoring inherited `PYTHONPATH`, user packages and the working directory. `--rollback-snapshot PATH` reuses an existing verified snapshot only when its logical database matches the qualified source. Preparation binds exact candidate bytes, scheduled components, snapshot bytes and prior publication controls. Database writes or changed inputs invalidate qualification; the identity checks detect drift and do not substitute for integrity verification.

For supported schema-17 state, the ordinary installer selects a checked 17→17 local publication. It validates the source-derived schema and actual history/current views under the one-use writer grant, without generic initialization, DDL or backfills. Exact missing candidate profiles are bound before admissions are held and rederived under the writer grant; conflicting existing definitions refuse. Profile insertion is restricted to that exact delta and its ledger/integrity entries. The parent independently checks the additions and compares every original row, stored declaration, qualification and sequence against the fresh WAL-aware image. Existing conversations retain their profile identities, and new profiles inherit no qualification. With no additions, the original ordinary-open-only path remains. New schema-17 local images live under the excluded `backups/local-upgrades/` root. Archive verification and any explicitly supplied historical rehearsal finish before the admission hold; database copy/comparison and ordinary startup validation remain in the quiet interval, with production duration unqualified.

History validation rejects updates or deletions prohibited unconditionally by the schema's immutable/retained-record contracts. A correctly hashed change and a restored current row cannot conceal an earlier forbidden mutation. This check shares the existing chain traversal; conditional conversation transition rules retain their separate validation obligations.

For the supported schema-16 predecessor, the ordinary installer selects a restricted 16→17 transaction. Release checks, candidate assembly, scheduled-input validation and any explicitly supplied historical rehearsal run before the quiet interval. The final admission boundary captures a synchronized SQLite image including committed WAL data under the native writer and journal fences. This is database-only local upgrade recovery; canonical external evidence and historical disaster backups stay in place. It is not a new standalone backup. The transaction compares every original operation column and key before replacement, restricts writes to its declared phases and retains current history/view integrity checks. Independent original-row, schema, sequence and integrity checks precede paired runtime/scheduler publication; ordinary startup validation remains mandatory. Unsupported predecessors keep the general route. On this restricted route, `--rollback-snapshot` supplies historical implementation evidence rather than the current local rollback image.

Local upgrade homes live under `acceptance/local-upgrades/`. Their status records distinguish online preparation, quiet copy, current-row checking, service stop, migration and startup, with elapsed work and resource observations; production duration remains unmeasured. Capture and restore copy into uniquely identified candidates, verify and synchronize the completed bytes, retain a ready checkpoint and publish atomically without replacing an existing member. Interrupted candidates remain diagnostic evidence; ordinary resumption reconstructs only the unfinished copy. A ready checkpoint completes publication without recopying, and an interrupted preparation rebinds the exact inputs and reuses its completed image only if current state still matches. Uncommitted partial members left by older installers are retained under the candidate directories before reconstruction. Once migration is dispatched, it is never redispatched from that home: maintenance recovery first excludes any surviving child, then retains a healthy publication or restores the exact image where eligible. Candidate-admitted work prevents rollback. A refused preauthorization preserves any late old-runtime commit. Old runtimes without an admission endpoint still require coordinated callers and completion of active work; reads remaining available do not imply writes remain available during this interval.

Failed, unsealed copy candidates under `backups/local-upgrades/` can be encoded losslessly with `ops.installer_local_evidence`. This maintenance command refuses active maintenance, ready checkpoints, published rollback images, hard links, redirected paths, sidecars and unsupported ACLs. It retains the original status, source identity, permissions and extended attributes, checkpoints each 64 MiB gzip unit, and independently decodes the complete byte sequence before retiring the raw candidate. The compact representation is diagnostic evidence, not a completed recovery point. Current service state and completed recovery images remain in place.

Select the existing shared-volume storage helper and its exact SHA, one failed home, and its exact capture candidate. The command reserves the explicit encoding allowance plus metadata space while preserving the helper's ordinary reserve and competing leases:

```bash
./.venv/bin/python -B -m ops.installer_local_evidence --storage "$STORAGE" --storage-sha256 "$STORAGE_SHA256" compact --home "$FAILED_HOME" --source "$UNSEALED_CANDIDATE" --maximum-encoded-bytes "$ENCODING_ALLOWANCE"
```

Resume with the same source, code and allowance; completed encoding units are checked and reused. `retained-evidence/<candidate-id>/record.json` reports completed bytes, units, verification/retirement phase, elapsed work, CPU, peak RSS and free space. A refused allowance or failed check leaves the raw source intact. To reconstruct the exact diagnostic bytes into a new file, use the retained record and its SHA; restoration reserves its full decoded size before creating the destination:

```bash
./.venv/bin/python -B -m ops.installer_local_evidence --storage "$STORAGE" --storage-sha256 "$STORAGE_SHA256" restore --record "$EVIDENCE_RECORD" --record-sha256 "$RECORD_SHA256" --to "$NEW_DIAGNOSTIC_FILE"
```

Each rehearsal has a private home under `runtime/migration-rehearsals/`, selected by exact snapshot, candidate, implementation and preparation identities. This home is outside backup's captured roots, so later backups do not recursively copy prior rehearsal payloads. `binding.json` fixes those inputs; `checkpoint.json` admits the restore, preservation baseline, migration and independent verification separately. The restored `data/`, baseline spool, native command, logs and receipts survive errors and parent death. `status.json` names completed, active, remaining and failed stages, elapsed time, resource observations and native progress files. Restore and preservation files expose their own incremental counters; an ETA remains unqualified until measured. Status files are observations, never migration authority.

To inspect or resume one exact rehearsal without publication, run from the source checkout with the same candidate, snapshot, evidence home and preparation limits:

```bash
./.venv/bin/python -B -m ops.installer_rehearsal --candidate "$CANDIDATE" --snapshot "$SNAPSHOT" --evidence "$REHEARSAL_HOME" --preparation-limits "$PREPARATION_LIMITS"
```

Resume revalidates retained input bytes, destination identity, stage receipts, preservation rows/files and the independent ledger. It reuses completed copy and baseline work. The native migration inherits the rehearsal lock, so a surviving child excludes another operator. Once migration is marked active, it is never dispatched again: only an exact native completion bound to its command and grant, followed by independent outcome verification, permits reconciliation. Otherwise the home remains available for inspection and a new explicit evidence home is needed for another rehearsal. An interrupted baseline capture can lose that active capture unit, while prior admitted stages remain intact. Backup/5 partial copying uses native restore checkpoints; legacy partial copying retains the existing restore behavior. Rehearsal success grants no live migration permission and replaces none of the later currentness, preservation or publication checks.

Canonical migration receives a one-use permit from the still-running installer while the scheduler exclusion and writer reservation are held. It can reuse the qualified rollback generation instead of taking a duplicate pre-migration snapshot. A saved receipt alone cannot authorize this handover: a lost parent, lost exclusion or mismatched request refuses before migration writes. Only migration and publication require stopping the prior service. The request-serving daemon uses launchd's `Interactive` process class; the scheduled snapshot uses `Background`.

Candidate workflow checks happen before shutdown. Publication checks core conversation and durable-run readiness, exact runtime identity and startup recovery. External workflow failures remain visible and block their own routes without making a working core service fail restoration. Installation does not establish every provider's availability or whole-release readiness.

A deployment can declare required provider entrypoints separately from core readiness. After publication and hold release, use [`provider_availability.py`](provider_availability.py) under the service account with the exact plist bound to the launched service, retain its JSON report, and require exit zero with `state: available` before claiming those providers are available:

```bash
./.venv/bin/python -B -m ops.provider_availability --service-plist "$SERVICE_PLIST" --require-provider openai
```

Repeat `--require-provider` for each required provider. The helper uses only that plist’s explicit PATH; optional providers remain uninspected. Missing entrypoints and inspection failures remain distinct. An unavailable provider does not roll back or stop a working core service. This momentary executable-discovery check does not qualify subscription login, model execution or future filesystem state; an edited but unloaded plist does not establish the running environment.

## Service diagnostics

The installed single-process daemon receives an explicit `serve --log-directory` from the installer's `LOG_ROOT` binding, normally `~/Library/Logs/Lattice/`. Private installations must bind their own `LOG_ROOT`; foreground or isolated `lattice serve` commands without this option retain Uvicorn's console logging and never select production log files implicitly. A directory belongs to one server process; Python's standard `RotatingFileHandler` does not coordinate multiple processes sharing a file.

`service.access.log` receives Uvicorn HTTP access records, and `service.diagnostic.log` receives Uvicorn server diagnostics and ordinary Python logging through the root logger. Uvicorn records do not also propagate to stream handlers. Each file rotates at 5 MiB and retains three numbered archives (`.1` newest through `.3` oldest), roughly 40 MiB combined. These new files and archives are disposable operational diagnostics at creation: rollover expires the oldest archive. This policy does not govern conversations, backup evidence or preserved pre-cutover history. Ring limits apply to normal formatted records; a single oversized record can exceed the threshold. Raw stdout/stderr, native-extension output and loggers with their own handlers bypass this policy; launchd's `service.stdout.log` and `service.stderr.log` remain fallback diagnostics with no automatic size bound.

At the planned service cutover, after the old daemon has stopped and all old stdout/stderr descriptors have closed, preserve both old files under a separate timestamped `history/` directory before starting the new daemon. Never name a preserved history file `service.access.log` or `service.diagnostic.log` in the active directory. Starting the new runtime creates the future ring without admitting old history into it. Renaming retains all bytes and reclaims no space. Compress closed history after restart with input preservation and byte verification. Within the operator's cleanup authority, retire the raw representation only after verifying that the compressed copy reproduces its exact bytes and that no consumer still requires the raw path; preserve the compressed history. No compression ratio or exclusive APFS saving is guaranteed by this policy.

## Provider execution duration

`LATTICE_PROVIDER_EXECUTION_SECONDS` sets the finite positive wall-clock execution duration, in seconds, for each newly dispatched provider attempt. The default is 900 seconds. Decimal seconds are accepted; zero, negative, nonnumeric and nonfinite values refuse service configuration. The resolved value is recorded in the existing provider journal `start.json.timeout_seconds`. Output and heartbeats do not reset that deadline. Renewable ownership continues to use its separate lease interval; this setting does not change lease acquisition, renewal, cancellation, output limits or recovery eligibility.

For a foreground service, set the variable in the environment of the installed `lattice serve` entrypoint before starting it. For managed launchd publication, supply `--provider-execution-seconds "$PROVIDER_EXECUTION_SECONDS"` to `ops/install.py` with the other installation inputs. It accepts the same finite positive seconds and writes the exact validated string into `EnvironmentVariables.LATTICE_PROVIDER_EXECUTION_SECONDS` in the emitted service plist at the existing planned cutover. No second manual plist edit or reload is needed. With no flag, upgrades preserve the captured service plist's configured value; initial publication or a prior plist without that key uses 900 seconds. Invalid preserved values refuse before cutover; an explicit valid flag replaces them. `--recover` restores or reconciles the retained publication and refuses a duration override. Ambient installer shell exports are not managed service configuration. The backup job's environment is unchanged. Restricted resumable preparation binds the resolved duration and refuses a different selection on resume. Do not edit an immutable runtime to change the duration.

Configuration is read at service startup, so changing this setting requires a service restart and does not alter an already running attempt. Install a newly built runtime containing the setting before configuring it; older runtimes ignore this environment key. The client `lattice invoke --timeout` / `LatticeClient.submit(..., timeout=...)` is only a wait budget: choose it separately if the client needs to wait for a longer execution. A longer execution duration does not recover a failed attempt, make a standalone invocation portable, bypass a provider's own limit or repair unrelated timeout causes.

## Online backup and status

The ordinary command uses the installed runtime's committed scheduled-backup settings. Its wrapper acquires the volume reservation, starts a detached worker, waits for an independently verified publication and returns a receipt bound to this invocation. No inherited lease descriptor is needed in the ordinary operator flow.

```bash
lattice backup --reason "operator checkpoint" --json
lattice backup --action status --job "$BACKUP_JOB_ID" --json
lattice backup --action cancel --job "$BACKUP_JOB_ID" --json
lattice backup --resume-job "$BACKUP_JOB_ID" --json
lattice status --json
```

Use the retained job ID from progress or the result. Status and cancellation operate on that exact job; cancellation is a request, not proof that work has already stopped or that a publication was removed. `--runtime PATH` explicitly selects an installed runtime containing `scheduled-backup.json`; omission resolves the runtime running the CLI. Missing or changed receipt-bound components refuse rather than falling back to checkout files. The service does not start a backup worker during ordinary startup.

`--reason` changes capture metadata while preserving installed resource settings. An explicit reason on resume must equal the retained job's reason; omit it to keep that reason. Normal backup does not accept a destination override or legacy partial-capture path: use configured resources and `--resume-job`. A wrapper deferral, missing receipt or failed independent verification cannot be reported as successful capture. The scheduled status file is an observation surface, not the completion authority for a new CLI invocation.

The configuration names absolute `source` and `control_root` paths, a reason, explicit worker and capture limits, a maximum protection age and the volume-reservation requirement; optional row limits and source revision can also be supplied. `worker_limits.wall_seconds` is required. Start retains the configuration, interpreter, code and external input identities before launch. An unresolved earlier job blocks a new scheduled successor. Missing verifier assembly is a visible deferral, never a successful unverified backup.

The [online capture](../lattice/snapshot_capture.py) uses SQLite's online backup API in page batches rather than holding the application writer lock across copying. Continuing writes can cause retries and budget refusal. The sealed database fixes the recovery point. Required recovery bytes come from immutable content-addressed admission records bound to that database. Mutable raw files are finite diagnostic observations over a capture interval; they do not establish acceptance of extra bytes or native provider continuation. Active legacy work without qualified admission boundaries refuses online capture.

Each job retains `request.json`, `status.json`, per-attempt logs and resource controls. Its capture work directory retains progress, copy checkpoints and the sealed generation. Status exposes completed, active, remaining and failed work, the latest durable checkpoint, elapsed time, throughput and resource observations. Unknown totals, unavailable observations and unqualified ETA remain explicit. A closed terminal or disconnected observer does not cancel a detached job; an orphaned job needs inspection and explicit resume.

Resume names the retained job and generation. It revalidates completed bytes and binds the exact runtime, code, configuration and source identity. It preserves an existing seal; interruption before a seal retries the same immutable request. Incompatible inputs refuse. A raced publication is reconciled through supervised resume, rather than silently issuing a second backup. Published snapshots are immutable.

`lattice status` reports `backup_protection`; `lattice doctor` requires current protected status. An unavailable configuration or protection read remains an explicit failure/unavailable state. Protection reports the last verified publication separately from the current attempt and service health. Age is measured from the sealed SQLite boundary, not publication completion. Reports distinguish overdue, unprotected, degraded, refused, uncertain clock and unqualified independent validation. A successful old backup can remain available after a newer attempt fails, while still being overdue or no longer applicable to the source. Later writes are outside its recovery boundary.

Limits cover page batches, restarts, deadline checks, WAL growth, staging, temporary spill and free-space checks. Worker controls can also request RSS, volume-growth and SQLite-heap budgets. These controls are cooperative or sampled where the OS does not enforce them, and status records that distinction. They do not prove a hard aggregate memory/disk ceiling, a worst-case filesystem-call duration or production responsiveness. Default numbers are not production calibration.

`lattice backup-legacy --to PATH --reason TEXT` is the explicit guarded maintenance snapshot command. Its `--resume PATH` adopts an unpublished partial capture and takes a fresh consistent database image. That path reserves writers while capturing the database and mutable files, then validates and copies immutable blobs outside the reservation. It is separate from the online worker and from installer rollback protection.

## Verify and restore

Restore into a new independent destination. With no snapshot argument, the CLI verifies published candidates under the canonical backup directory and configured worker generations, then selects the newest unambiguous sealed recovery boundary:

```bash
lattice restore --to "$NEW_DESTINATION" --json
```

Hidden unfinished generations are excluded. A failed candidate verification, mismatched source, unknown legacy clock among multiple candidates, or tied newest boundary refuses selection; discovery does not silently fall back to an older image. Discovery identifies a historical recovery boundary, not proof that a generation is fresh enough for current protection policy.

To choose a specific snapshot or recover with explicit verifier settings:

```bash
lattice restore "$SNAPSHOT_PATH" --to "$NEW_DESTINATION" --operator-config "$BACKUP_OPERATOR_CONFIG" --json
```

`--runtime PATH` selects installed recovery settings; `--operator-config PATH` supplies them explicitly and takes precedence. An explicit snapshot without either option uses the verifier's source defaults. Configured row and spill limits govern independent verification. The CLI verifies Backup/5 capture bytes before restore and detached historical evidence afterward. Its result names the selected source and destination; default discovery also reports the recovery boundary.

For a separate check, run the [independent verifier](verify_snapshot_v5.py) from the matching source checkout with an interpreter containing that runtime's modules. The restored SQLite image must be frozen and standalone, not live and WAL-backed:

```bash
"$RUNTIME_PYTHON" ops/verify_snapshot_v5.py capture "$SNAPSHOT_PATH"
"$RUNTIME_PYTHON" ops/verify_snapshot_v5.py restore "$NEW_DESTINATION/lattice.sqlite3" --blobs "$NEW_DESTINATION/blobs" --pointer "$NEW_DESTINATION/acceptance/historical-restore.json"
```

The verifier reconstructs expected evidence from base ledger rows and content-addressed bytes rather than accepting the producer's success flag.

Restore writes an independent destination and retains sibling work checkpoints for interrupted copies. A retry of the same Backup/5 source and destination can validate its existing publication; a different existing destination is not overwritten. Before publication, restore verifies copied bytes, preserves historical records and records an explicit detached-history boundary. Captured running executions become historical; their saved process identities do not authorize signals, input replay or automatic provider continuation. Continuation requires a new explicit action under current authority. Legacy snapshot formats remain readable through their existing restore path.

Private historical CLI deliveries can bind [`historical_cli_process.run`](../lattice/historical_cli_process.py) when an ordinary noninteractive caller shares its parent's process group. It launches a genuine child group with inherited standard streams, forwards termination signals and preserves signal exits. An owner-pipe watcher ends remaining members if the caller disappears. Already-foreground entries and genuine enclosing restore custody retain their direct route; the helper does not create guardian authority or implement shared-terminal job control. Source support does not select or qualify an installed historical CLI delivery.

Local snapshots do not establish off-machine protection. Service health alone does not prove either backup freshness or restored-history completeness.

## Recover interrupted maintenance

One kernel-backed `maintenance.lock` excludes another installer or recovery process for the entire operation. It is never unlinked. Before stopping service jobs, the installer retains prior selectors, shim/plist bytes, rollback snapshot and recovery phase in private `maintenance.json`. SIGTERM, SIGINT and SIGHUP enter restoration; a killed process leaves that record for the next operator.

```bash
./.venv/bin/python ops/install.py --recover
```

Recovery also runs before the next normal installation. A pre-cutover admission record releases only its exact hold while preserving the prior publication and database; changed controls or a foreign hold refuse recovery. Once migration or publication begins, recovery follows the retained phase. A healthy interrupted publication is retained. Otherwise active work or newly admitted candidate state prevents unsafe restoration. Database restoration is checkpointed before prior jobs restart, so repeated recovery cannot erase subsequently served work.

Failed candidate databases and SQLite sidecars remain under private `acceptance/failed-upgrades/`. Failed restoration retains the recovery record and leaves an incompatible prior runtime stopped. Recovery requires this command or a subsequent installer; there is no independent watchdog claim.

## Qualification tools

Restore custody source checks use the reviewed helper composition through `LATTICE_RESTORE_HELPERS`. Run `tests/restore_custody_checks.py` explicitly with that variable set; the module requires those helpers and does not participate in ordinary test discovery. `tests/test_restore_composition.py` is self-contained and remains in ordinary discovery. These synthetic process checks cover inherited descriptions, descendant settlement, initialization forwarding and protected-control refusal; they do not establish installed restore readiness. Preserve the exact helper source binding with each qualification result. The explicit `assembled_recovery_checks.py`, `protected_recovery_checks.py` and `recovery_materialization_checks.py` modules cover the shared recovery monitor, exact output/control admission, pre-open allocation and producer seeding. `parent_binding_checks.py` also takes `LATTICE_COMBINED_SOURCE`, `LATTICE_LEGACY_MANIFEST` and `LATTICE_FROZEN_CUSTODY` to check a named composition against its retained predecessor. Preserve successful settlement records with `-o tmp_path_retention_policy=all` when they support a qualification claim.

`install.admit_production_writers(plan_path, qualification, validator=...)` publishes the four protected-domain markers under the installer maintenance lock and continuing worker/repository exclusion. Supply the original absolute production plan, sealed qualification reference and its source-bound validator after native qualification. Repeat the same call after interruption: the retained `production-admitting` maintenance record preserves its exact inputs, and the fourth marker activates the complete domain. Recovery preserves writes accepted after activation; ordinary installer rollback refuses this transition. A source test or a previously validated file does not substitute for the live exclusions or native admission evidence.

[`authenticated_acceptance.py`](authenticated_acceptance.py) authors the complete synthetic freestyle graph through the running service, optionally qualifies workspace and native provider sessions, induces a typed provider failure, restarts launchd, and writes a content-bound acceptance report under the canonical data root. It never imports a personal corpus or records provider response text in the report.

[`qualify_release.py`](qualify_release.py) runs the fixed source and consumer suites plus the complete authenticated provider-profile matrix. [`qualify_interruption.py`](qualify_interruption.py) proves an installed daemon can reconcile an active provider lease after a process crash. [`qualify_browser.py`](qualify_browser.py) drives the installed cockpit and reconstructs its freestyle journey from base ledger records. [`qualify_restore.py`](qualify_restore.py) continues a dormant browser-qualified branch, takes a configured online backup, restores it into a separate private root and continues from restored ancestry. It observes the canonical service without restarting or stopping it. This is an explicit live-provider qualification operation; source fixtures do not establish that it has run on the installed runtime.

Use the selected immutable runtime's CLI and Python, an existing browser receipt, and fresh restored-root and output paths. Backup publication uses installed settings; the helper has no backup-destination override:

```bash
"$RUNTIME_PYTHON" ops/qualify_restore.py --installed-lattice "$RUNTIME/.venv/bin/lattice" --runtime-manifest "$RUNTIME/runtime.json" --browser-receipt "$BROWSER_RECEIPT" --axisvi-root "$AXISVI_ROOT" --base-url "$LATTICE_BASE_URL" --data-root "$LATTICE_DATA_DIR" --restored-root "$NEW_DESTINATION" --output "$RESTORE_RECEIPT"
```

Before starting the private restored service, the helper independently verifies capture bytes and detached publication with installed recovery limits and retains the exact standalone pre-continuation SQLite image. Keep that image, the preflight report, snapshot, restored root and receipt together. Retention needs space for another database copy; configured verifier spill limits do not cap this retained evidence. The private service pins `LATTICE_HOST=127.0.0.1` in its launch environment, uses its own port and excludes the canonical Outport and workflow-pack bindings. It stops only after readiness and idle-work checks succeed. An unresolved continuation or active work leaves the private service running with its identity and logs retained for inspection; do not blindly repeat the helper after that outcome. The private destination must remain exclusive to this qualification operator.

`LatticeRestoreContinuationReceipt/2.0` records the detached state's own digest, exact capture identity and observed service boots. Deliberate detachment changes the source state. The closure verifier rechecks the retained publication independently, then checks the later ledger and historical receipts for preserved completed rounds, pending request bytes and ancestry. Version 1 receipts retain their explicit legacy byte-equality and canonical-restart requirements. Neither version is interchangeable with an unverified success report.

[`build_execution_closure_bundle.py`](build_execution_closure_bundle.py) binds the exact generated-object evidence set into one canonical closure bundle. [`verify_execution_consolidation.py`](verify_execution_consolidation.py) is the independent closure boundary for Lattice 0.3 execution. It reads base SQLite tables, content-addressed blobs, raw runtime receipts, immutable provider profiles, installed package and binary attestations, consumer source trees, historical journal bytes, and exact credential canaries. It refuses `lattice_execution_ready` when the installed runtime manifest is absent or any execution evidence is unresolved.

Source census uses Git's live-file inventory within an ordinary worktree. An explicitly selected directory ignored by a parent worktree is inspected as its own filesystem scope; parent scratch rules cannot make that selected source disappear. Root-relative dependency/archive exclusions still apply. A failed Git scope check is an inspection failure, not an empty successful census.

[`qualify_context.py`](qualify_context.py) qualifies Claude's provider-facing context representation through the installed service. `prepare RUN_ROOT --fixture-dir DIAGNOSTIC_ROOT` freezes the retained packaging diagnostic's original synthetic eligibility prompt/schema, five cases, runner hashes, and installed runtime before any model call. `run RUN_ROOT --case CASE_ID` performs exactly one case in the declared order: `eligibility`, `parent_a`, `parent_b`, `edited_join`, `conflicting_references`. Run with the source environment's Python after a clean install. Every started case is reserved permanently; a failure, timeout, changed input, or missing earlier result stops admission. On interruption, inspect the case's sealed invocation and native journals rather than resubmitting. Requests have no tools or network authority; the 120-second bound cancels only that case. Exact answers, source quotations, and raw provider receipts—not a model's self-assessment—determine the result. Retain the run directory and native journals; no production queue is dispatched.

[`qualify_conversation_native.py`](qualify_conversation_native.py) qualifies the exact installed Fable 5.1 read-only route one round at a time. Run it with the current immutable runtime's Python and a private run directory. `prepare` freezes the runtime, executable, route, runner and unpredictable canaries; `run --step completed-first`, then `completed-continued`, proves ordinary native recall. `admit --boundary completed` publishes that independent capability before the interruption cases. `interrupted-first` cancels at exposed activity before terminal output, and `interrupted-continued` must recall the token without file retrieval or a new input channel before `admit --boundary interrupted`. Each started round is reserved permanently; provider failures stop advancement. `reconcile --step STEP` finishes a lost operator acknowledgement from its existing journal without dispatching again. A separately proven completed boundary remains usable if later qualification fails. Raw journals remain private, and immutable qualification receipts bind the actual installed package tree and executable.

```text
ops/
├── README.md                    Operations-boundary map and deployment contract
├── authenticated_acceptance.py Authenticated freestyle graph and recovery acceptance
├── build_execution_closure_bundle.py Exact immutable evidence-bundle assembler
├── install.py                   Verified installer, upgrade switch, state cutover, and launchd publisher
├── historical_custody/          Bound historical archive adoption and original-address registration
├── qualify_browser.py           Installed cockpit journey and ledger reconstruction
├── qualify_context.py           Bounded Claude context, edited join, and attribution canaries
├── qualify_conversation_native.py Independently admitted ordinary/interrupted native recall
├── qualify_interruption.py      Active-work crash and lease-reconciliation proof
├── qualify_release.py           Fixed suites, consumers, and provider-profile canaries
├── qualify_restore.py           Online backup, isolated detached restore, and continuation
└── verify_execution_consolidation.py Independent execution-boundary verifier
```

The installed service never imports the development checkout. Runtime state, versioned environments, and backups live under `~/Library/Application Support/Lattice/`; logs live under `~/Library/Logs/Lattice/`. `~/.local/bin/lattice` is a stable executable shim that binds this personal deployment to AXISVI and follows the atomically selected runtime, so it works from any shell directory.
