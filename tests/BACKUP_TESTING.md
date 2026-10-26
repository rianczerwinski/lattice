# Backup operator tests

Run the packaged operator checks from a Lattice source checkout with its development dependencies installed:

```sh
python -m pytest -q tests/test_backup_operator.py
```

These checks require no AXISVI checkout, external storage integration, installed schedule or service. Their mutable stores and controls are pytest fixtures. `test_real_scheduled_capture_and_retained_controls` binds a fixture-owned external file and checks its exact retained hash; the file is never executed. Verifier routing doubles establish assembly behavior only; `test_real_store_with_supplied_independent_verifier` uses the packaged independent verifier.

## Explicit external wrapper checks

`backup_wrapper_checks.py` is deliberately outside pytest's default filename patterns. It is an additional explicitly selected suite, not a set of skipped tests in the standalone suite. Selecting it without its external dependency produces a setup failure with the required variable names. Collection itself does not import the external dependency.

Supply these environment variables before selecting the external checks:

| Variable | Required value |
|---|---|
| `LATTICE_TEST_STORAGE_DIR` | Absolute directory containing the candidate `storage.py` and `lattice_backup.py`. Use an isolated reviewed candidate before changing the wrapper used by the installed schedule. |
| `LATTICE_TEST_STORAGE_SHA256` | Expected lowercase SHA-256 of that candidate's `storage.py`, taken from its reviewed source binding. |
| `LATTICE_TEST_BACKUP_SHA256` | Expected lowercase SHA-256 of that candidate's `lattice_backup.py`, taken from its reviewed source binding. |

Do not derive the expected hashes from an unreviewed mutable live wrapper as a substitute for checking the candidate identity. Both source files must match before either is imported. The fixture loads those exact paths regardless of `sys.path` or cached modules, restores module bindings after each test, and binds storage state beneath `tmp_path` before loading wrapper defaults. There is no implicit sibling-directory or temporary-directory lookup.

```sh
python -m pytest -q tests/backup_wrapper_checks.py
```

| Check | Setup and observation |
|---|---|
| `test_wrapper_real_verifier_active_source_and_foreground_progress` | Uses `lattice_env` and the existing active-provider fixture to plant a running attempt without calling a provider. The real candidate wrapper, worker and independent verifier must complete while foreground commits continue. All storage status is fixture-local. |
| `test_wrapper_death_retains_volume_lease_in_supervisor_and_capture` | Uses a fixture-owned wrapper process and the shared operator lifecycle harness. Killing that process must leave the actual kernel lease held by the live capture, then release it after child completion. The verifier double covers routing and lifecycle only. |

The external integration owns its separate `tests/test_lattice_backup.py`, including historical completion, overdue exact-generation resume and healthy reporting checks. Select that exact candidate test file separately with Lattice importable through the chosen interpreter or `PYTHONPATH`; its local wrapper import is relative to the candidate test file. This does not require copying the external integration into Lattice or changing the installed wrapper. Neither suite establishes production budget calibration or installed scheduler activation.
