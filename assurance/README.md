# assurance/

Frozen inputs and finding-to-proof obligations for the installed Lattice remediation generations.

```text
├── baseline.json    Pre-implementation revisions, source hashes, runtime versions, and initial checks
├── findings.json    Last installed finding → implementation → oracle → false-mutation closure ledger
└── history/         Immutable prior ledger generations
```

## Active work

[Handoff presentation and model enrollment](assistant-handoff-qualification.md) records exact subscription evidence and the procedure for qualifying new receiving models.

[Recoverable conversations](recoverable-conversations/README.md) owns the A–F implementation checkpoints and independent acceptance obligations for first-class model-operated child conversations. Its status distinguishes source implementation from installed recovery qualification and the Fable 5.1 pilot.

[Native approvals](native-approvals-20260912T093656/README.md) retains installed Claude/SDK initialization, guarded bidirectional transport and process-ownership evidence, and the independently reviewed exact-action ledger/cockpit checkpoint. The native operator approval route remains unqualified; local ledger or transport evidence does not enable it.

[Unledgered harness messaging plane](../dev/prior-art/M7-steward-federation.md) (§0) records an unverified exposure observed 2026-09-26: Claude Code enables cross-session messaging by default, the Claude adapter in [`lattice/execution/adapters.py`](../lattice/execution/adapters.py) launches without `--bare` or a settings override, and a 2026-09-12 run journal shows an inbox socket bound during an invocation, so another local Claude session could deliver text into a running invocation outside the context manifest. [The M6 report](../dev/prior-art/M6-governed-research.md) independently infers the same seam for harness-loaded instruction files reaching the blinded countersearcher. No injection was observed; the effect of the existing isolation flags (`--safe-mode`, empty setting sources, strict MCP configuration) on that socket is unverified, and the adapter is unchanged as of 2026-11-20. The open obligation is one bounded probe: launch an isolated invocation under the installed flags and attempt delivery from a second session. A refused or absent socket closes the finding; an accepted delivery is a manifest-truth defect.

[Claude context RCA](context-rca-20260911T165954.json) records the completed twelve-call diagnostic campaign. In the reduced two-answer task, removing only four `Source:`/`Status:` lines changed refusal to correct extraction; restoring them reproduced refusal, and the pair held with changed numbers. Expected diagnostic refusals no longer trigger consecutive-failure stops, while the campaign ceiling and operational-error controls remain. The individual metadata contributor, full edited-join qualification, and production remedy remain open. [The prior stop snapshot](context-rca-20260910T132542.json) remains immutable evidence.

[Claude context qualification](context-qualification-20260909T182639.json) records a partial installed repair: standalone synthetic tasks pass, but the edited join and two bounded presentation variants receive provider refusals. It binds the retained result snapshots and installed runtime without declaring broader continuation or production readiness.

[`../CONVERSATION-FIRST-REMEDIATION-PLAN.md`](../CONVERSATION-FIRST-REMEDIATION-PLAN.md) defines the program. `findings.json` closes its 24 findings against installed runtime `0.2.0-cb5e27b25e30-eeef1ba475f6`, authenticated acceptance artifact `artifact:f6d95938-5c4b-47b0-b811-bb7eba4b555d`, and post-acceptance recovery artifact `artifact:bb8eeb55-ed7e-42c0-9f64-3b463ac90345`. It is intentionally immutable evidence for that installed generation, not a certification of subsequent source changes. Current source assurance and its proof limits are stated in the repository README until another installed-runtime qualification produces a new generated findings object. Provider-owned opacity and the unavailable Gemini qualification remain explicit proof limits rather than silently counted as proved.
