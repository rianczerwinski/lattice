"""Interruption-safe pytest outcomes for the ordinary installer assurance gate.

This is a local cache, not a release attestation. Every invocation recollects
the full suite. Only completed setup/call/teardown outcomes under the same
source/environment binding may be deselected; failures are always retried.
Launch receipts retain replayable parent settings and name withheld controls
without exposing their credential-bearing values or weakening cache identity.
"""
from __future__ import annotations

import fcntl
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

import pytest

try:
    from _pytest.subtests import SubtestReport
except ImportError:
    # Older pytest versions have no native subtest report type. Unrecognized
    # extra call reports remain ordinary phases and cannot grant completion.
    SUBTEST_REPORT_TYPES = ()
else:
    SUBTEST_REPORT_TYPES = (SubtestReport,)

CHECKPOINT_ENV = "LATTICE_SOURCE_CHECKPOINT"
ACTIVE_ROOTS_ENV = "LATTICE_SOURCE_CHECK_ROOTS"
REPLAYABLE_ENVIRONMENT_KEYS = frozenset({"PATH", "PYTHONPATH", "LANG", "LC_ALL", "TZ"})


def _json(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def _verification_environment() -> dict[str, str]:
    selected = {key: value for key, value in os.environ.items()
                if key.startswith(("PYTEST_", "LATTICE_", "UV_", "PROVIDER_RESOURCE_"))
                or key in REPLAYABLE_ENVIRONMENT_KEYS}
    selected.pop(CHECKPOINT_ENV, None)
    return selected


def _environment_observation(selected: dict[str, str]) -> dict:
    # Prefix-selected controls may carry credentials. Keep their names, never
    # their values; an incomplete replay must remain visible as incomplete.
    withheld = sorted(set(selected) - REPLAYABLE_ENVIRONMENT_KEYS)
    return {
        "contract": "LatticeSourceCheckEnvironment/1",
        "sha256": hashlib.sha256(_json(selected)).hexdigest(),
        "values": {key: value for key, value in selected.items()
                   if key in REPLAYABLE_ENVIRONMENT_KEYS},
        "withheld_keys": withheld,
        "replay_complete": not withheld,
        "scope": "Selected parent source-check controls before pytest adds its internal paths; not the complete process environment",
    }


def _atomic(path: Path, value: object) -> None:
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}")
    with temporary.open("xb") as handle:
        handle.write(_json(value) + b"\n")
        handle.flush()
        os.fsync(handle.fileno())
    temporary.replace(path)


def native_restic(*, required: bool = True) -> Path | None:
    """Select the real repository-test executable; absence never becomes a skip."""
    explicit = os.environ.get('LATTICE_QUALIFICATION_RESTIC')
    expected = os.environ.get('LATTICE_QUALIFICATION_RESTIC_SHA256')
    if expected and not explicit:
        raise ValueError('LATTICE_QUALIFICATION_RESTIC_SHA256 requires an explicit executable')
    if explicit and not Path(explicit).is_absolute():
        raise ValueError('LATTICE_QUALIFICATION_RESTIC must be absolute')
    selected = explicit or shutil.which('restic')
    if selected is None:
        if required:
            raise RuntimeError('native repository checks require restic on PATH or LATTICE_QUALIFICATION_RESTIC')
        return None
    path = Path(selected).resolve(strict=True)
    if not path.is_file() or not os.access(path, os.X_OK):
        raise OSError(f'native repository dependency is not executable: {path}')
    if expected:
        with path.open('rb') as stream:
            actual = hashlib.file_digest(stream, 'sha256').hexdigest()
        if actual != expected:
            raise ValueError('native repository executable differs from LATTICE_QUALIFICATION_RESTIC_SHA256')
    return path


def historical_test_entry() -> Path:
    explicit = os.environ.get('LATTICE_TEST_REGISTRATION_ENTRY')
    if explicit and not Path(explicit).is_absolute():
        raise ValueError('LATTICE_TEST_REGISTRATION_ENTRY must be absolute')
    base = Path(__file__).resolve().parents[1]/'ops/historical_custody'
    selected = Path(explicit) if explicit else base/('portable/register.py' if sys.platform == 'linux' else 'register.py')
    return selected.resolve(strict=True)


def native_dependency_binding() -> dict:
    path = native_restic(required=False)
    dependencies = {'restic': None}
    if path is not None:
        with path.open('rb') as stream:
            digest = hashlib.file_digest(stream, 'sha256').hexdigest()
        dependencies['restic'] = {'path': str(path), 'sha256': digest}
    entry = historical_test_entry()
    code = entry.parent/'code'
    if not all((code/name).is_file() for name in ('history.py', 'verify_history.py', 'initialization.py')):
        raise ValueError('historical test helper source roster is incomplete')
    members = [entry]
    for member in code.rglob('*.py'):
        if len(members) >= 64:
            raise ValueError('historical test helper source roster exceeds 64 files')
        members.append(member)
    roster = {}
    for member in sorted(members):
        if member.stat().st_size > 1024 * 1024:
            raise ValueError('historical test helper source exceeds 1MiB per file')
        with member.open('rb') as stream:
            roster[str(member)] = hashlib.file_digest(stream, 'sha256').hexdigest()
    dependencies['historical_helper'] = roster
    return dependencies


def verification_binding(root: Path, release_inputs: tuple[str, ...]) -> dict:
    # Callers first require clean release inputs. Tree entries bind their bytes
    # without invalidating assurance for a commit to an unrelated journal.
    entries = subprocess.check_output(
        ["git", "ls-files", "-s", "-z", "--", *release_inputs], cwd=root,
    )
    environment = _verification_environment()
    return {
        "contract": "LatticeSourceCheckCache/1",
        "source": hashlib.sha256(entries).hexdigest(),
        "python": [str(Path(sys.executable).resolve()), sys.version, platform.platform()],
        "packages": sorted({(d.metadata["Name"], d.version) for d in importlib.metadata.distributions()}),
        # Never retain credential-bearing environment values in a receipt.
        "environment": hashlib.sha256(_json(environment)).hexdigest(),
        "native_test_dependencies": native_dependency_binding(),
    }


def run_pytest(root: Path, python: Path, binding: dict, *, arguments: tuple[str, ...] = ()) -> Path:
    try:
        ancestors = json.loads(os.environ.get(ACTIVE_ROOTS_ENV, '[]'))
    except (ValueError, RecursionError) as error:
        raise RuntimeError('invalid source verification ancestry') from error
    if not isinstance(ancestors, list) or any(not isinstance(path, str) or not Path(path).is_absolute() for path in ancestors):
        raise RuntimeError('invalid source verification ancestry')
    ancestors = [str(Path(path).resolve()) for path in ancestors]
    checkout = str(root.resolve())
    if checkout in ancestors:
        raise RuntimeError('recursive source verification of the same checkout refused; stub the source-check helper in orchestration tests')
    # Direct script children start with their script directory, and an editable
    # environment may otherwise resolve Lattice from a different checkout.
    inherited_pythonpath = os.environ.get('PYTHONPATH', '')
    pythonpath = checkout + (os.pathsep + inherited_pythonpath if inherited_pythonpath else '')
    binding = dict(binding, pytest_arguments=list(arguments), source_imports={
        'protocol': 1, 'root': checkout,
        'pythonpath_sha256': hashlib.sha256(_json(pythonpath)).hexdigest(),
    }, fixtures={'protocol': 2, 'root': str(Path(tempfile.gettempdir()).resolve()),
        'policy': 'neutral execution; failed evidence copied to check bank; passed fixtures disposable'})
    identity = hashlib.sha256(_json(binding)).hexdigest()
    home = root / ".pytest_cache" / "lattice-source" / identity
    home.mkdir(parents=True, exist_ok=True)
    binding_path = home / "binding.json"
    if binding_path.exists():
        if json.loads(binding_path.read_bytes()) != json.loads(_json(binding)):
            raise RuntimeError("source verification cache binding differs")
    else:
        _atomic(binding_path, binding)
    environment = dict(os.environ, **{
        CHECKPOINT_ENV: str(home),
        ACTIVE_ROOTS_ENV: json.dumps([*ancestors, checkout]),
        "PYTHONPYCACHEPREFIX": str(home / "bytecode"),
        "PYTHONPATH": pythonpath,
    })
    # Fixtures must not inherit checkout ignore rules or be mistaken for a
    # development import by the installed-runtime verifier. Keep native paths
    # short; the launch receipt binds their external diagnostic location.
    attempt = uuid.uuid4().hex
    temporary = Path(tempfile.mkdtemp(prefix='lattice-source-')).resolve()
    git_context = subprocess.run(['git', '-C', str(temporary), 'rev-parse', '--show-toplevel'],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
    if git_context.returncode == 0:
        temporary.rmdir()
        raise RuntimeError('source verification requires a temporary directory outside Git worktrees')
    command = [str(python), "-m", "pytest", "-q", "-p", "ops.source_verification",
               "--basetemp", str(temporary), *arguments]
    _atomic(home / f"launch-{attempt}.json", {
        "command": command, "binding": identity, "temporary": str(temporary),
        "recorded_at": time.strftime('%Y%m%dT%H%M%S', time.gmtime()), "clock": "UTC",
        "source_environment": _environment_observation(_verification_environment()),
        "retention": "keep failed/interrupted originals; copy failed fixtures to check bank; passed fixtures disposable after completion",
    })
    result = subprocess.run(command, cwd=root, env=environment, check=False)
    if result.returncode:
        retained = home / f'fixtures-{attempt}'
        partial = home / f'.fixtures-{attempt}.partial'
        try:
            shutil.copytree(temporary, partial, symlinks=True)
            partial.rename(retained)
        except OSError as error:
            _atomic(home / f'fixtures-{attempt}.json', {'state': 'copy-failed',
                'original': str(temporary), 'partial': str(partial), 'error': str(error)})
            raise RuntimeError(f'source pytest gate failed ({result.returncode}); fixture copy failed: {error}; original: {temporary}; outcomes: {home}') from error
        _atomic(home / f'fixtures-{attempt}.json', {'state': 'retained',
            'original': str(temporary), 'copy': str(retained),
            'basis': 'post-pytest diagnostic copy; original paths remain available; not a resumable native snapshot'})
        raise RuntimeError(f"source pytest gate failed ({result.returncode}); retained outcomes: {home}")
    summary = json.loads((home / "summary.json").read_bytes())
    roster = json.loads((home / "collection.json").read_bytes())
    completed = _completed(home)
    if (summary["state"] != "passed" or not roster or set(roster) - completed.keys()
            or summary["collected"] != len(roster)):
        raise RuntimeError(f"incomplete source verification coverage: {home}")
    shutil.rmtree(temporary)
    return home


def _completed(home: Path) -> dict[str, dict]:
    completed = {}
    for path in sorted(home.glob("attempt-*.jsonl")):
        with path.open("rb") as handle:
            for line in handle:
                # Only a final torn append may be absent. It grants no reuse.
                if not line.endswith(b"\n"):
                    break
                record = json.loads(line)
                phases = record["phases"]
                if record["nodeid"] in completed or not _terminal(phases):
                    continue
                completed[record["nodeid"]] = record
    return completed


def _terminal(phases: list[dict]) -> bool:
    if any(type(p.get('subtest', False)) is not bool
           or (p.get('subtest', False) and p['when'] != 'call') for p in phases):
        return False
    if any(p["outcome"] not in {"passed", "skipped"} for p in phases):
        return False
    # Native subtests are additional outcomes within one parent call, not
    # extra parent call phases. Their failures above still forbid admission.
    phases = [p for p in phases if not p.get('subtest', False)]
    if [p["when"] for p in phases] == ["setup", "call", "teardown"]:
        return phases[0]["outcome"] == phases[-1]["outcome"] == "passed"
    return ([p["when"] for p in phases] == ["setup", "teardown"]
            and phases[0]["outcome"] == "skipped" and phases[-1]["outcome"] == "passed")


def status(home: Path) -> dict:
    """Reconcile an interrupted observation against the kernel ownership lock."""
    summary = json.loads((home / "summary.json").read_bytes())
    with (home / "lock").open("rb") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return dict(summary, ownership_held=True)
        return dict(summary, ownership_held=False,
                    state="interrupted" if summary["state"] == "running" else summary["state"])


def pytest_configure(config):
    selected = os.environ.get(CHECKPOINT_ENV)
    if selected:
        config.pluginmanager.register(_CheckpointPlugin(Path(selected)), "lattice-source-checkpoint")


class _CheckpointPlugin:
    def __init__(self, home: Path):
        self.home = home
        self.lock = (home / "lock").open("a+b")
        fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        self.completed = _completed(home)
        self.reports: dict[str, list[dict]] = {}
        self.roster: list[str] = []
        self.roster_set: set[str] = set()
        self.active: str | None = None
        self.reused = 0
        self.started = time.monotonic()
        self.journal = (home / f"attempt-{uuid.uuid4().hex}.jsonl").open("xb")

    @pytest.hookimpl(trylast=True)
    def pytest_collection_modifyitems(self, config, items):
        self.roster = [item.nodeid for item in items]
        self.roster_set = set(self.roster)
        path = self.home / "collection.json"
        if path.exists() and json.loads(path.read_bytes()) != self.roster:
            raise pytest.UsageError("source verification collection changed under the same binding")
        _atomic(path, self.roster)
        selected, reused = [], []
        for item in items:
            (reused if item.nodeid in self.completed else selected).append(item)
        self.reused = len(reused)
        items[:] = selected
        config.hook.pytest_deselected(items=reused)
        self._status("running")

    def pytest_runtest_logstart(self, nodeid, location):
        self.active = nodeid
        self._status("running")

    def pytest_runtest_logreport(self, report):
        phases = self.reports.setdefault(report.nodeid, [])
        phase = {"when": report.when, "outcome": report.outcome,
                       "duration": report.duration, "wasxfail": getattr(report, "wasxfail", None),
                       "subtest": isinstance(report, SUBTEST_REPORT_TYPES)}
        if report.failed:
            phase['diagnostic'] = {'longrepr': report.longreprtext, 'sections': report.sections}
        phases.append(phase)
        # Failures are useful evidence before teardown or the full suite ends.
        # These partial records still fail _terminal and grant no reuse.
        if report.failed or report.when == "teardown":
            record = {"nodeid": report.nodeid, "phases": phases}
            self.journal.write(_json(record) + b"\n")
            self.journal.flush()
            os.fsync(self.journal.fileno())
        if report.when == "teardown":
            if _terminal(phases):
                self.completed[report.nodeid] = record
            self.active = None
        if report.failed or report.when == "teardown":
            self._status("running")

    def _status(self, state: str):
        records = dict(self.completed)
        records.update({node: {'phases': phases} for node, phases in self.reports.items()})
        subtests = {outcome: sum(phase.get('subtest', False) and phase['outcome'] == outcome
                                for node, record in records.items() if node in self.roster_set
                                for phase in record['phases'])
                    for outcome in ('passed', 'failed', 'skipped')}
        _atomic(self.home / "summary.json", {
            "state": state, "collected": len(self.roster), "reused": self.reused,
            "completed": len(self.roster_set & self.completed.keys()),
            "remaining": len(self.roster_set - self.completed.keys()),
            "active": self.active,
            "failed": sum(any(p["outcome"] == "failed" for p in phases)
                          for phases in self.reports.values()),
            "elapsed_seconds": time.monotonic() - self.started,
            "skipped": sum(any(p["outcome"] == "skipped" for p in record["phases"])
                           for node, record in self.completed.items() if node in self.roster_set),
            "subtests": subtests,
        })

    def pytest_sessionfinish(self, session, exitstatus):
        complete = bool(self.roster) and not (set(self.roster) - self.completed.keys())
        # Pytest reports NO_TESTS_COLLECTED when the full, unchanged roster was
        # reused. Collection errors and genuinely empty suites remain failures.
        if exitstatus == pytest.ExitCode.NO_TESTS_COLLECTED and complete:
            session.exitstatus = pytest.ExitCode.OK
        self._status("passed" if complete and session.exitstatus == 0 else "incomplete")
        self.journal.close()
        self.lock.close()


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("status",))
    parser.add_argument("home", type=Path)
    arguments = parser.parse_args()
    print(json.dumps(status(arguments.home), indent=2))
