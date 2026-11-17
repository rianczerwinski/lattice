# fixtures/

Portable test-only inputs that keep Lattice's assurance suite independent of any external AXISVI project checkout.

`google_profiles83.json` retains exact predecessor and successor definitions for eleven historical Gemini models. Installer tests treat newer model families as unchanged baseline rows and compare the migrated definitions with these frozen successors.

`provider-partial-messages.jsonl` is a synthetic 1,024-record provider stream used to compare production, transport and derived-index progress.

`scheduled_storage/` retains the exact backup wrapper and storage reservation implementation used by installer scheduler tests. Their digests are asserted in `test_scheduler_publication.py`; tests copy them into private candidate generations and run the candidate's actual configuration parser and verifier without an external checkout or environment override.

`first_upgrade_schema.json` retains the schema-only predecessor definitions used to test historical trigger compatibility. It contains no conversation or application rows; compatibility tests independently exercise mutation refusal and permitted diagnostic wording.

`claude-metadata17.json` contains neutral protocol examples for recovery metadata classification. The associated regressions preserve uncertainty for incomplete actions and stable legacy effect identities; no captured conversation content is included.
