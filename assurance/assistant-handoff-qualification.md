# Handoff presentation and model enrollment

A Lattice handoff can present a selected parent reply with its original author or as a prior assistant turn for the receiving model. Original-author presentation is the default. In the composer, choose a completed parent reply and use its presentation selector. API clients request the native option with `"presentation": "assistant"` on the reply’s ancestry selection. The CLI uses the same selection in the JSON supplied to `lattice batch-preview` and `lattice batch-create`. The original invocation, model, exact reply and preceding question remain bound in the sealed record. Only the receiving transcript changes.

Native presentation uses an isolated text-only Claude transcript on the `compiled-fresh` subscription profile. An unsupported native request fails before dispatch. Replay preserves the choice. Workflow extraction rejects native presentation until its format can represent it.

## Subscription verification

The source regression covers all 54 model IDs declared on fresh-execution subscription profiles. It checks original-author rendering and native admission or refusal, then a separate mutation test replaces the real author and proves that even a correctly rehashed manifest is rejected. Live evidence applies to the exact model and harness in the table.

| Subscription route and model | Original author | Receiving assistant |
| --- | --- | --- |
| Claude Code · `claude-haiku-5-5` | Live, exact reply in wire `user` content | Live, exact reply in wire `assistant` content |
| Claude Code · `claude-sonnet-5-5` | Live, exact reply in wire `user` content | Live, exact reply in wire `assistant` content |
| Claude Code · `claude-opus-5-5` | Live, exact reply in wire `user` content | Live, exact reply in wire `assistant` content |
| Claude Code · `claude-fable-5-2` | Live, exact reply in wire `user` content | Live, exact reply in wire `assistant` content |
| Codex · `gpt-6.2-sol` | Live, official CLI returned the planted answer from the compiled handoff | Unavailable. Installed `ThreadResumeParams.history` is marked internal |
| Grok Build · `grok-4.7` | Live, official CLI returned the planted answer from the compiled handoff | No qualified entry for synthetic assistant history |
| Muse Code · `muse-spark-1.3-contributor` | Live, official CLI returned the planted answer from the compiled handoff | No qualified entry for synthetic assistant history. Installed session-history option controls read-back |
| Antigravity · `gemini-4-hydrogen-low` | Pre-dispatch block. Google requires account verification | No qualified entry for synthetic assistant history |
| Kimi and other unenrolled routes | No qualified subscription adapter | No qualified subscription adapter |

The 2026-12-04 observations are retained in private `dev/assistant-role-live-check/`. Exact Claude wire pairs are in `claude-haiku-{attributed,native}/`, `claude-sonnet55-{attributed,native}/`, `claude-opus55-{attributed,native}/`, and `claude-fable52-{attributed,native}/`. The observed harnesses were Claude Code 2.1.322, Codex 0.171.0-alpha.13.2, Grok Build 1.0.77, and Muse Code 1.3.0. The other successful probes verify compiled input and real CLI output. Individual live checks for the remaining model IDs are pending.

## Enroll an exact model

1. Discover the exact model ID through the official subscription harness. Add it to the existing [route catalog](../lattice/execution/adapters.py) if needed. Confirm that the selected executable and execution profile can use this model.
2. Run the [model matrix regression](../tests/test_invocation_batches.py) and one synthetic case per supported live mode. Use a separate new gitignored `dev/` directory for each case and a supported effort level.
3. Inspect the sealed handoff, request and CLI receipt. Require the planted answer, original authorship and exact model identity. For native presentation, require the imported text exactly once in a wire assistant message and absent from the user prompt. For the attributed control, require the original author in compiled input and the reply in user content wherever wire capture is available. Record the CLI boundary when the wire body is opaque. Keep native presentation disabled until that route proves it.
4. Add the exact route, model, harness revision, result and private proof reference to this record. Record account, budget and model-availability blocks explicitly. Re-run after a provider boundary changes. Use the authorized subscription and synthetic fixtures.

From the Lattice repository root, run the source regression and the applicable one-call cases. `--inspect` reads retained evidence without dispatching.

```bash
./.venv/bin/python -B -m pytest -q tests/test_invocation_batches.py -k 'attribution_policy or native_assistant_handoff'
./.venv/bin/python -B -m ops.qualify_assistant_handoff dev/enrollment-haiku-original anthropic claude-haiku-5-5 attributed
./.venv/bin/python -B -m ops.qualify_assistant_handoff dev/enrollment-haiku-native anthropic claude-haiku-5-5 native
./.venv/bin/python -B -m ops.qualify_assistant_handoff dev/enrollment-haiku-native --inspect
```

Before accepting handoffs on a shared installation, retain the compatible manifest reader for historical recovery. Older readers cannot read the new `assistant_history` field or the parent labels that include the original model. Earlier attributed records remain readable by the new reader.
