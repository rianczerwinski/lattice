"""Resource/startup composition contract regressions."""
from pydantic import TypeAdapter
from typing import Any
from lattice.supervisor import ExecutionSupervisor


def test_health_failure_window_is_bounded_and_typed_json_serializable():
    supervisor = ExecutionSupervisor(None)
    for n in range(80):
        supervisor._startup_recovery_failures.append({'error': str(n)})
    failures = supervisor.startup_recovery_failures
    assert len(failures) == 32
    assert failures[0] == {'error': '48'}
    assert TypeAdapter(dict[str, Any]).dump_json({'startup_recovery_failures': failures})
