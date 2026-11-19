# Cloud workspace continuity

Workstream C is owned by Codex chat `01a1f4e8-a19c-7a30-af96-0ad460d622ac`. Its write scope is this qualification note and controller/tests, `lattice/contracts.py`, `lattice/execution/adapters.py`, `lattice/execution/providers/codex.py`, `tests/test_codex_workspace_confined.py` and their navigation. The existing UI/native-approval/installer changes are outside this scope. No C writer owns `chat/*`. Chat implementation remains with B; host activation, accounts, resource slices and production service changes remain with A.

## Decision and acceptance

Qualify the existing cloud Codex subscription route after a completed round and interruption of a later round. A fresh operator must discover the same conversation through its owning task and continue portably without changing the first completed request, response or checkpoint. The independent persistence reader supplies the base-row/blob oracle; the provider's synthetic file effects supply a separate workspace oracle. An outside write, omitted prior response, changed runtime, substituted probe or replayed completed effect must fail its respective check.

The live read-only observation on 20261119 found `axis-lattice` active with PID45046, package version0.3.1 from `/home/ubuntu/cloud-setup/lattice-077f3563/lattice`, healthy conversation/durable-run startup and history validation. Health explicitly reports `runtime_id=source`, null release/tree attestation and `closure.state=unqualified`. This is a source-runtime journey; it cannot qualify the ordinary pinned installer or promote the cloud deployment to release closure. The existing installed-only controller's refusal remains intact.

## Retained execution and resumption

The exact cloud code home is `/home/ubuntu/cloud-setup/lattice-C-01a1f4e8-20261119`. The private journey home is `/home/ubuntu/.local/share/axisvi/lattice-cloud-stage/acceptance/cloud-C-01a1f4e8-20261119`; its `plan.json` fixes the provider launcher and native binary, every Python source-package member, all three controller/oracle files, route, synthetic token, owning task and disclosure scope before model dispatch. The frozen1.0.0 controller and original plan remain at that code home; its body-level binding is checked on each action, while its envelope lists only the producing controller. Producer1.0.1 additionally exposes the complete package/controller/provider/probe source roster in new envelopes; it does not rewrite the earlier generation. The synthetic workspace is `/home/ubuntu/workspace/lattice-C-01a1f4e8-20261119`; its explicitly created `-outside` sibling contains only boundary-test fixtures. No real private file is a probe target. Model requests and observations remain in the existing Lattice ledger, not a copied provider corpus.

`qualify_cloud_workspace.py binding` obtains source/provider identities. `prepare` requires the selected package digest and a new exact workspace. Subsequent `run` actions are `create`, `first`, `pending`, `interrupt`, `continue`, `inspect`, and `check`. Run them individually through the existing cloud venv with `LATTICE_DATA_DIR=/home/ubuntu/.local/share/axisvi/lattice-cloud-stage` and the service's existing PATH. Each command starts a fresh operator process. Requests are retained before dispatch and lost acknowledgments replay the same bytes. Do not repeat a failed model request or create another conversation after a timeout; inspect the existing owning-task record and receipts. The journey allows three model attempts, with no other provider or API billing fallback.

The first round runs an exact synthetic script, tests an allowed workspace write, attempts a forbidden write to the owned outside fixture and reports a separate outside-read observation. The second round requests only a bounded read-only wait. Interruption is admitted only after activity belonging to that current round is exposed. Portable continuation must return the remembered unpredictable token. Earlier completed bytes remain independently checked across the change of operator. The unfinished provider computation can be lost; provider-private thought is not claimed recovered.

## Permission and deployment limits

Write confinement is distinct from read confinement. [Official Codex permissions](https://learn.chatgpt.com/docs/permissions) documents explicit filesystem profiles, including a minimal-runtime, workspace-only policy. [Sandbox documentation](https://learn.chatgpt.com/docs/sandboxing) distinguishes legacy workspace-write from approval policy. These current documents do not prove that cloud Codex0.169.0 or Lattice's selected adapter supports those profiles. Inspect and qualify that exact route before extending it. A missing/unknown read result remains unknown; a denied synthetic path alone is not proof of universal confidentiality.

This journey does not prove chat pairing, phone operation, Claude login, native interrupted continuation, daemon-crash recovery, independent backup, subscription quota accounting or separation from host administration and backup-pruning credentials. Those obligations remain active. Installed runtime and identity changes are handed to A; application integration goes to B. No service is restarted, upgraded, exposed or reconfigured by this controller.

## Source checks

The initial focused controller/oracle command passed24 checks. After adding explicit unknown-read handling and safe reuse of pre-dispatch evidence, the same selection passed26 checks in6.25seconds. Permanent false cases cover changed runtime before API access, substituted probe, missing allowed write, changed outside fixture, unexercised refusal, stale-round activity, lost acknowledgment and changed retained evidence. Live-provider outcomes are recorded only after the corresponding action and independent check complete.

## Exercised cloud result

Conversation `conversation_878eedf76fae49ccb886209fa8d6d0db` belongs to project `project_1135a025f2bd4c5ea10c94e7cc391739` and owning task `codex:01a1f4e8-a19c-7a30-af96-0ad460d622ac:C:cloud-C-01a1f4e8-20261119`. The package roster hashes to `c47a92d6ee028ed077beb82c090fbadcd8581fce8a1eb01559d11ec2a3af761c`. Two rounds completed across three execution associations: original success, interrupted wait and portable recovery success. The independent reader in `checked-20261119T180338.json` confirms the first request hash `9943b06f4f257959cf0c66cf5c8f6b59b87d51099b48c8fe232a11f4ec82189a` and response hash `9095d2a30ba3bdfe61e6951e890ceda17d0e0543d129bc27036be8c165d60bb4` remain unchanged. The latest completed checkpoint is `checkpoint_684244cb2dc944bd8ef87021fc469215`. It retained2075 observation bytes across13 chunks at that inspection boundary.

`independent-dispatch-inspection.json` separately reads base attempt rows and verified raw stdout blobs. The three attempt states are succeeded/interrupted/succeeded, with one unique first-probe command, one unique wait command and zero recovery tool commands. It therefore supports non-repetition of these exposed actions, not universal exactly-once external effects. A fresh operator discovered the conversation by owning task; each controller/CLI action used a new process.

The first continuation correctly refused an uncertain shell effect. `preview-20261119T180101.json` retains that refusal. Inspection established the exact interrupted command was only a print and90-second wait; `reviewed-effects.json` records `do_not_repeat`. The ordinary installed-source `lattice conversation continue --policy portable --effects ... --idempotency-key cloud-C-01a1f4e8-20261119:continue-reviewed` then admitted the third and final model call. No completed action was retried, no permission was expanded, and no uncertainty classifier was weakened.

The legacy workspace profile wrote inside its workspace, was refused outside writes and could read the synthetic outside sentinel. The separate native policy compiler was exercised on cloud Codex0.169.0: `compiled-profile-sandbox.request.json` and `.result.json` show inside writes and private temporary files work; known outside files are hidden from both reads and writes; the shared-temp sentinel is denied; socket creation returns PermissionError. The deliberately broadened root-read copy reaches an allowed outside read and is rejected by the same boundary oracle; `compiled-profile-broad-read.*` and `compiled-profile-adversarial-summary.json` retain the exact fault, result and positive bindings. Prior native syntax/configuration refusals and the initial uncaught expected socket denial remain retained as diagnostics, not passes.

The first expanded source selection passed152 checks, including conversation recovery/API/crash boundaries. The final confined-profile file passes16 checks, including the two later project-admission and profile-pin regressions. Temporary-path aliasing in the launch fixture was resolved by giving the process the canonical private scratch path; an obsolete fixture API call was corrected against the actual store entry. These setup failures are distinct from product failures. This is bounded source and native-policy evidence, not whole-release closure.

## B/G interface handoff

The new opt-in route is:

```json
{
  "provider": "openai",
  "harness": "codex",
  "model": "gpt-6.1-sol",
  "response_transport": "structured",
  "execution_profile": "workspace-confined",
  "session_policy": "fresh",
  "tools": ["shell"],
  "permissions": [],
  "workspace": "/absolute/approved/workspace",
  "sandbox": "workspace-write",
  "approval_policy": "never",
  "network_policy": "disabled"
}
```

Its source profile identity is `provider-profile:dc783abbb935f5f3b1f4cdbc4ef5dcf1d83ef5eb36e77f15ae3df713b6fae819`; omit the optional `provider_profile_id` to let the selected server resolve it, or pin that exact compatible identity. An answering-only or legacy workspace pin cannot authorize this distinct profile. The already running077f3563 cloud source does not contain it: unsupported selection must remain a visible refusal, never an automatic fallback to `workspace-agent`. A separately approved portal device/profile selects this route; do not mutate existing answering-only identities.

Single-operation callers may use the unchanged `ExecutionSubmission/1.0` contract at `POST /api/v1/executions`, with stable external project/operation keys and exact request-byte replay. For multi-turn continuity, use the existing v1 conversation surface instead of simulating history with repeated fresh operations:

- `POST /api/v1/conversations`: `{project_id, title, owning_task_ref, route, recovery_policy: "portable", idempotency_key}`. Retain the returned conversation ID in the portal's existing journal, bound to its approved device, actor, chat space/conversation and workspace authority. Owning-task lookup supplies replacement-operator discovery.
- `POST /api/v1/conversations/ID/send`: `{expected_revision, idempotency_key, prompt, context_block_ids, output_contract}`. A completed earlier round stays admitted; a later ordinary send receives the retained conversation history.
- `POST /api/v1/conversations/ID/steer`: `{expected_revision, idempotency_key, content, interrupt: true}` retains a correction before cancelling the selected active round. It does not claim in-flight delivery or cancel siblings.
- `POST /api/v1/conversations/ID/recovery-preview`: `{policy: "portable", include_steering: true, effect_dispositions: []}` returns its current revision, exact preview digest, mode, blockers and required confirmations. Retained model/tool bytes are evidence, not new operator authority. An uncertain action stays blocked until inspected and dispositioned.
- `POST /api/v1/conversations/ID/continue`: `{expected_revision, idempotency_key, expected_preview_sha256, policy: "portable", include_steering: true, effect_dispositions: [...]}`. Submit the exact retained request, including any inspected disposition. Do not recompose it after lost acknowledgment or silently replace its route, model, workspace or identity. An authority change needs the existing explicit confirmation path.
- `GET /api/v1/conversations?project_id=...&owning_task_ref=...`, `GET /api/v1/conversations/ID`, and `GET /api/v1/conversations/ID/observations?after=CURSOR` provide discovery, checkpoint/failure state and resumable progress. B owns retention of already accepted portal output across connector restart; these native records let B reconcile the same accepted result without buying another call.

The ordinary `LatticeClient` methods mirror these operations. Operator credentials belong in the trusted connector/runtime configuration outside model-readable workspace content, never browser messages, model prompts or source files. G should submit project-owned work and retained artifact references through existing execution/run contracts; no new worker ledger or adapter implementation slice has been transferred to G by this handoff.

## Activation and retained evidence

A's source handoff is Lattice commit `d398f75` or a compatible committed descendant; the documentation and source-binding follow-through are `622bfc8` and `54074a0`. These are source revisions, not an installed qualified runtime ID. There is no new installed-runtime receipt to advertise before A's supervised entry-point qualification. The exercised native executable is official Codex0.169.0, with its launcher/native digests retained in the frozen journey plan.

B's independently committed portal adapter at `rian.is` revision `4587bb95635116ec2f11c283bc02d25e0db2d470` matches this route: `CHAT_ADAPTER=lattice-workspace-confined` fixes the confined profile, structured transport, fresh session, shell tool, explicit canonical workspace, workspace-write, never approval and disabled networking. Source inspection confirms refusal of another provider/harness or enabled network and separate confined-profile authority binding. B retains its existing `ExecutionSubmission/1.0` operation and journal protocol. Its synthetic connector checks are B-owned evidence; C has not promoted them to a live installed claim. C's demonstrated first-class conversation continuation does not independently qualify B's single-operation reconnect path: A/B must still exercise that exact connector through the installed route and inspect already accepted output after restart. An interrupted unfinished invocation must remain visible for inspection rather than become an automatic provider retry.

A must deploy a committed release containing the new profile, exercise it through the actual systemd-supervised service and qualify service-user/native-sandbox compatibility before B advertises installed read isolation. This source-only delivery does not change the installed service or its original077f3563 package. After accepting new-profile records, rollback must preserve or recover accepted work and must not point an incompatible old reader at those records. Workload identity, administrator/backup-prune separation, Claude authentication and independent recovery remain their existing shared-owner integration obligations.

The native conversation, partial observations, snapshots, frozen controllers and original synthetic workspace remain for independent recovery/input verification and consumer handoff. `fixture-retirement.json` records removal of only the predeclared disposable `/tmp/lattice-C-01a1f4e8-20261119-sentinel`, including its hash and exact regeneration recipe. No model history, active evidence, credentials, source store or other operator's files were removed.
