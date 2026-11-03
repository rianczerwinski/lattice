# Historical predecessor fixture

`pre_actor.sql` retains the 28c4515 DDL with eight original CREATE TABLE statements from their introduction commits. The test executes Store’s real additive and actor-binding migrations to schema 16; it does not use the admission-reference builder. Historical declarations and hashes are listed in `sources.json`. No captured database rows or live schema declarations are used.

`rename_release.sql` is the exact DDL literal from 28c4515; it exercises a later starting point where several tables were already created in their fresh layout. Both fixtures execute the same real migrations, preserving the original table-specific insertion defaults and ledger column order.
