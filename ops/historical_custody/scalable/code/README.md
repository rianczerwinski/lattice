# Scalable recovery catalogue

`catalogue.py` imports the original bounded JSONL stream into SQLite, records completed file proofs in bounded transactions, and checks complete declared membership without Python population dictionaries or directory-wide filename lists. `initialization.py` publishes its initial schema and ownership marker together.

The caller must own the source operation and its native capacity lease before creating a catalogue. SQLite uses an 8 MiB page-cache target, disk temporary storage and a 2 GiB main-database ceiling; these are not a hard whole-process RAM limit or a substitute for journal/spill/native-process admission. Each committed batch is reusable. An interruption can lose at most the active 128-entry proof batch. A changed file, directory, descriptor, source root or plan refuses continuation.

The catalogue is producer evidence. An independent original-inventory, filesystem and database verifier must establish recovery before it can support source retirement.

A reused file proof checks its recorded filesystem identity rather than rereading that payload. This cold-source checkpoint cache is not a fresh corruption check. Independent restored-byte verification remains mandatory.
