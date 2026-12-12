"""Drop finalization-failure precedence in memory against a planted peer."""

import hashlib
from pathlib import Path
import sys
import types

import pytest

from lattice.execution import sdk_runner
from lattice.execution.journal import write_new_json


destination = Path(sys.argv[1]).resolve()
if destination.exists() or destination.with_suffix(".input.json").exists():
    raise FileExistsError("mutation evidence cannot be reused")
root = Path(__file__).resolve().parents[2]
source_path = Path(sdk_runner.__file__)
source = source_path.read_text()
old = "    if finalizer_errors:\n"
assert source.count(old) == 1
mutant = types.ModuleType("lattice.execution._runner_mutant")
mutant.__package__ = "lattice.execution"
exec(compile(source.replace(old, "    if False:  # planted acceptance despite failed finalization\n"), str(source_path), "exec"), mutant.__dict__)
test_path = root / "tests/test_sdk_runner.py"
selector = str(test_path) + "::test_final_result_cannot_hide_a_withdrawal_failure"
paths = [source_path, test_path, root / "lattice/execution/adapters.py", root / "lattice/execution/native_approval.py", root / "lattice/execution/sdk_transport.py", root / "uv.lock", Path(__file__)]
bindings = {str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}


class Observation:
    def __init__(self):
        self.reports = []

    def pytest_runtest_logreport(self, report):
        self.reports.append({"nodeid": report.nodeid, "when": report.when, "outcome": report.outcome, "detail": str(report.longrepr) if report.failed else None})


write_new_json(destination.with_suffix(".input.json"), {"retention": "keep", "mutation": "drop callback-finalization failure precedence after valid native result", "source_bindings": bindings, "selector": selector, "scope": "in-memory runner mutation; pinned SDK with a synthetic Python peer and planted ledger, no native provider or production data", "disposable": "pytest-owned planted database/journals; decisive evidence retained"})
observer = Observation()
original = sdk_runner._run
sdk_runner._run = mutant._run
try:
    code = pytest.main([selector, "-q"], plugins=[observer])
finally:
    sdk_runner._run = original
failures = [report for report in observer.reports if report["outcome"] == "failed"]
rejected = code == 1 and len(failures) == 1 and failures[0]["when"] == "call" and 'assert failure.value.kind == "harness_failure"' in failures[0]["detail"] and "operator_interruption" in failures[0]["detail"]
write_new_json(destination, {"source_bindings": bindings, "pytest_exit_code": int(code), "rejected_at_intended_assertion": rejected, "reports": observer.reports})
if not rejected:
    raise SystemExit("mutation did not reach the intended assertion")
