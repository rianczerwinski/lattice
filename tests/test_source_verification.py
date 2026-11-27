from __future__ import annotations

import json
import hashlib
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

import pytest

from ops.source_verification import ACTIVE_ROOTS_ENV, CHECKPOINT_ENV, _completed, _terminal, run_pytest, verification_binding, status


def fixture(tmp_path: Path, code: str):
    root = tmp_path / "source"
    root.mkdir()
    (root / "pytest.ini").write_text("[pytest]\n")
    (root / "test_sample.py").write_text(code)
    return root


def environment(monkeypatch):
    # Child tests run ordinary pytest, with this source plugin on its import path.
    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).parents[1]))
    monkeypatch.delenv("PYTEST_ADDOPTS", raising=False)


def test_native_launch_retains_parent_environment_without_credential_values(tmp_path, monkeypatch):
    environment(monkeypatch)
    marker = 'synthetic-private-source-control-62f8'
    private_keys = {'LATTICE_DIAGNOSTIC_TEST_SECRET', 'PYTEST_DIAGNOSTIC_TEST_SECRET',
                    'UV_DIAGNOSTIC_TEST_SECRET', 'PROVIDER_RESOURCE_DIAGNOSTIC_SECRET'}
    for key in private_keys:
        monkeypatch.setenv(key, marker)
    monkeypatch.setenv('PATH', os.environ['PATH'] + os.pathsep + str(tmp_path/'tool directory'))
    monkeypatch.setenv('LANG', 'C')
    monkeypatch.setenv('LC_ALL', 'C')
    monkeypatch.setenv('TZ', 'Etc/UTC')
    expected_values = {key: os.environ[key] for key in ('PATH', 'PYTHONPATH', 'LANG', 'LC_ALL', 'TZ')}
    selected = {key: value for key, value in os.environ.items()
                if key.startswith(('PYTEST_', 'LATTICE_', 'UV_', 'PROVIDER_RESOURCE_')) or key in expected_values}
    selected.pop(CHECKPOINT_ENV, None)
    expected_digest = hashlib.sha256(json.dumps(selected, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    root = fixture(tmp_path, '''import os
def test_native_environment():
    assert os.environ['LATTICE_DIAGNOSTIC_TEST_SECRET'] == 'synthetic-private-source-control-62f8'
    assert os.environ['TZ'] == 'Etc/UTC'
''')
    home = run_pytest(root, Path(sys.executable), {'fixture': 'source-environment-observation'})
    raw = next(home.glob('launch-*.json')).read_bytes()
    launch = json.loads(raw)
    observed = launch['source_environment']
    assert marker.encode() not in raw, 'source launch receipt exposed a credential-bearing control'
    assert observed['values'] == expected_values
    assert observed['sha256'] == expected_digest
    assert private_keys <= set(observed['withheld_keys'])
    assert observed['replay_complete'] is False
    assert launch['clock'] == 'UTC' and len(launch['recorded_at']) == 15
    assert json.loads((home/'summary.json').read_bytes())['completed'] == 1


def test_environment_observation_distinguishes_absent_empty_and_withheld_controls():
    from ops.source_verification import _environment_observation

    absent = _environment_observation({'PATH': '/usr/bin'})
    empty = _environment_observation({'PATH': '/usr/bin', 'PYTHONPATH': ''})
    assert absent['values'] == {'PATH': '/usr/bin'}
    assert empty['values'] == {'PATH': '/usr/bin', 'PYTHONPATH': ''}
    assert absent['sha256'] != empty['sha256']
    assert absent['replay_complete'] is empty['replay_complete'] is True
    assert absent['withheld_keys'] == empty['withheld_keys'] == []
    withheld = _environment_observation({'PATH': '/usr/bin', 'UV_PRIVATE_CONTROL': 'private'})
    assert withheld['values'] == absent['values']
    assert withheld['sha256'] != absent['sha256']
    assert withheld['withheld_keys'] == ['UV_PRIVATE_CONTROL']
    assert withheld['replay_complete'] is False


@pytest.mark.parametrize('control', ['PROVIDER_RESOURCE_BASELINE', 'PROVIDER_RESOURCE_SCHEDULER'])
def test_resource_sample_variant_changes_source_cache_binding(tmp_path, monkeypatch, control):
    # Native executable identity is independent of the selected sample variant.
    monkeypatch.setattr('ops.source_verification.native_dependency_binding', lambda: {'fixture': 'unchanged'})
    for key in ('PROVIDER_RESOURCE_BASELINE', 'PROVIDER_RESOURCE_SCHEDULER'):
        monkeypatch.delenv(key, raising=False)
    subprocess.run(['git', 'init', '-q', str(tmp_path)], check=True)
    (tmp_path/'code.py').write_text('value = 1\n')
    subprocess.run(['git', 'add', 'code.py'], cwd=tmp_path, check=True)
    ordinary = verification_binding(tmp_path, ('code.py',))
    monkeypatch.setenv(control, '1')
    alternate = verification_binding(tmp_path, ('code.py',))
    assert alternate['environment'] != ordinary['environment'], 'different resource sample reused the ordinary cache identity'
    assert {key: value for key, value in alternate.items() if key != 'environment'} == {
        key: value for key, value in ordinary.items() if key != 'environment'}
    monkeypatch.delenv(control)
    assert verification_binding(tmp_path, ('code.py',)) == ordinary


@pytest.mark.parametrize('alias', [False, True])
def test_same_checkout_reentry_is_rejected_before_any_process_or_cache(tmp_path, monkeypatch, alias):
    root = fixture(tmp_path, 'def test_unused(): pass\n')
    ancestor = root
    if alias:
        ancestor = tmp_path / 'source-alias'
        ancestor.symlink_to(root, target_is_directory=True)
    monkeypatch.setenv(ACTIVE_ROOTS_ENV, json.dumps([str(ancestor)]))
    monkeypatch.setattr(subprocess, 'run', lambda *args, **kw: pytest.fail('recursive child launched'))
    with pytest.raises(RuntimeError, match='recursive source verification'):
        run_pytest(root, Path(sys.executable), {'different_binding': True})
    assert not (root / '.pytest_cache').exists()


@pytest.mark.parametrize('ancestry', ['not JSON', '{}', '[1]', '["relative"]'])
def test_invalid_ancestry_refuses_before_process_admission(tmp_path, monkeypatch, ancestry):
    monkeypatch.setenv(ACTIVE_ROOTS_ENV, ancestry)
    monkeypatch.setattr(subprocess, 'run', lambda *args, **kw: pytest.fail('invalid ancestry launched a child'))
    with pytest.raises(RuntimeError, match='invalid source verification ancestry'):
        run_pytest(tmp_path, Path(sys.executable), {})


def test_native_child_cannot_reenter_its_checkout_with_a_new_binding(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, '''from pathlib import Path
import sys,pytest
from ops.source_verification import run_pytest
def test_nested():
    marker = Path("dispatches")
    with marker.open("a") as stream: stream.write("once\\n")
    assert marker.read_text().splitlines() == ["once"], "recursive child reached a second test dispatch"
    with pytest.raises(RuntimeError, match="recursive source verification"):
        run_pytest(Path.cwd(), Path(sys.executable), {"fixture":"nested-with-another-binding"})
''')
    # Different fixture roots remain valid children of the outer source suite.
    home = run_pytest(root, Path(sys.executable), {'fixture': 'native-recursion-boundary'})
    assert (root / 'dispatches').read_text() == 'once\n'
    assert json.loads((home / 'summary.json').read_bytes())['completed'] == 1


def test_direct_script_child_imports_qualified_checkout_before_ambient_pythonpath(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, '''from pathlib import Path
import subprocess,sys
def test_direct_child():
    result = subprocess.run([sys.executable,"-B",str(Path("scripts/probe.py").resolve())],
        check=True,capture_output=True,text=True)
    Path("observed-origin").write_text(result.stdout)
    assert Path(result.stdout.strip()).resolve() == Path("source_identity.py").resolve()
''')
    (root / 'source_identity.py').write_text('MARKER="qualified checkout"\n')
    scripts = root / 'scripts'
    scripts.mkdir()
    (scripts / 'probe.py').write_text('from pathlib import Path\nimport source_identity\nprint(Path(source_identity.__file__).resolve())\n')
    ambient = tmp_path / 'ambient'
    ambient.mkdir()
    (ambient / 'source_identity.py').write_text('MARKER="unrelated editable checkout"\n')
    monkeypatch.setenv('PYTHONPATH', os.pathsep.join([str(ambient), os.environ['PYTHONPATH']]))
    home = run_pytest(root, Path(sys.executable), {'fixture': 'direct-child-source-binding'})
    assert Path((root / 'observed-origin').read_text().strip()) == root / 'source_identity.py'
    assert json.loads((home / 'binding.json').read_bytes())['source_imports']['root'] == str(root.resolve())


def test_child_import_environment_change_cannot_reuse_old_outcomes(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, 'def test_count():\n    with open("dispatches","a") as out: out.write("once\\n")\n')
    first = run_pytest(root, Path(sys.executable), {'fixture': 'child-import-context'})
    assert run_pytest(root, Path(sys.executable), {'fixture': 'child-import-context'}) == first
    assert (root / 'dispatches').read_text().splitlines() == ['once']
    monkeypatch.setenv('PYTHONPATH', os.pathsep.join([str(tmp_path / 'another-path'), os.environ['PYTHONPATH']]))
    second = run_pytest(root, Path(sys.executable), {'fixture': 'child-import-context'})
    assert second != first
    assert (root / 'dispatches').read_text().splitlines() == ['once', 'once']


def test_completed_tests_are_reused_but_failed_tests_are_retried(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, '''from pathlib import Path
def test_pass():
    with open("dispatches", "a") as f: f.write("pass\\n")
def test_retry(tmp_path):
    with open("dispatches", "a") as f: f.write("retry\\n")
    (tmp_path / "retained.txt").write_text("native failure evidence")
    Path("fixture-location").write_text(str(tmp_path))
    assert Path("allow").exists()
''')
    binding = {"fixture": "unchanged"}
    with pytest.raises(RuntimeError, match="gate failed"):
        run_pytest(root, Path(sys.executable), binding)
    prior_fixture = Path((root / "fixture-location").read_text())
    bank = next((root / ".pytest_cache/lattice-source").iterdir())
    launches = [json.loads(path.read_bytes()) for path in bank.glob('launch-*.json')]
    assert len(launches) == 1
    assert prior_fixture.is_relative_to(Path(launches[0]['temporary']))
    assert not Path(launches[0]['temporary']).resolve().is_relative_to(root.resolve())
    evidence = next(bank.glob('fixtures-*.json'))
    retained = json.loads(evidence.read_bytes())
    assert retained['state'] == 'retained'
    relative = prior_fixture.relative_to(Path(launches[0]['temporary']))
    assert (Path(retained['copy']) / relative / 'retained.txt').read_text() == 'native failure evidence'
    (root / "allow").touch()
    home = run_pytest(root, Path(sys.executable), binding)
    assert (prior_fixture / "retained.txt").read_text() == "native failure evidence"
    assert (root / "dispatches").read_text().splitlines() == ["pass", "retry", "retry"]
    summary = json.loads((home / "summary.json").read_bytes())
    assert (summary["collected"], summary["reused"], summary["remaining"]) == (2, 1, 0)
    launches = [json.loads(path.read_bytes()) for path in bank.glob('launch-*.json')]
    assert len({path['temporary'] for path in launches}) == len(launches) == 2
    run_pytest(root, Path(sys.executable), binding)
    assert (root / "dispatches").read_text().splitlines() == ["pass", "retry", "retry"]
    # A changed verification context cannot borrow old passed outcomes.
    run_pytest(root, Path(sys.executable), {"fixture": "changed"})
    assert (root / "dispatches").read_text().splitlines()[-2:] == ["pass", "retry"]


def test_fixture_execution_does_not_inherit_the_source_git_context(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, '''from pathlib import Path
import subprocess
def test_neutral_fixture(tmp_path):
    result = subprocess.run(['git', '-C', str(tmp_path), 'rev-parse', '--show-toplevel'], capture_output=True)
    assert result.returncode != 0, result.stdout
    assert not tmp_path.resolve().is_relative_to(Path.cwd().resolve())
''')
    subprocess.run(['git', 'init', '-q', str(root)], check=True)
    home = run_pytest(root, Path(sys.executable), {'fixture': 'neutral-git-context'})
    launch = json.loads(next(home.glob('launch-*.json')).read_bytes())
    assert not Path(launch['temporary']).exists(), 'passed fixture data was declared disposable'


def test_collection_drift_cannot_be_hidden_by_saved_pass(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, "def test_old(): pass\n")
    run_pytest(root, Path(sys.executable), {"fixture": 1})
    (root / "test_sample.py").write_text("def test_new_collection_member(): pass\n")
    with pytest.raises(RuntimeError, match="gate failed"):
        run_pytest(root, Path(sys.executable), {"fixture": 1})


def test_failure_diagnostic_survives_kill_during_its_teardown(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, '''from pathlib import Path
import sys,time,pytest
def test_completed(): pass
@pytest.fixture
def stalled_teardown():
    yield
    Path("teardown-entered").touch()
    while not Path("release").exists(): time.sleep(.01)
def test_failed(stalled_teardown):
    print("CAPTURED_SOURCE_FAILURE",file=sys.stderr)
    assert False,"RETAINED_SOURCE_ASSERTION"
''')
    home = root/'checkpoint'
    home.mkdir()
    command = [sys.executable,'-m','pytest','-q','-p','ops.source_verification']
    with (root/'interrupted.log').open('wb') as output:
        process = subprocess.Popen(command,cwd=root,
            env=dict(os.environ,**{CHECKPOINT_ENV:str(home)}),stdout=output,stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic()+15
            while not (root/'teardown-entered').exists():
                assert process.poll() is None
                assert time.monotonic()<deadline
                time.sleep(.02)
            process.kill()
            assert process.wait(timeout=5)==-signal.SIGKILL
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
    records = [json.loads(line) for path in home.glob('attempt-*.jsonl') for line in path.read_text().splitlines()]
    failed = [phase for row in records for phase in row['phases'] if phase['outcome']=='failed']
    assert len(failed)==1
    assert 'RETAINED_SOURCE_ASSERTION' in failed[0]['diagnostic']['longrepr']
    assert any('CAPTURED_SOURCE_FAILURE' in text for name,text in failed[0]['diagnostic']['sections'])
    assert set(_completed(home))=={'test_sample.py::test_completed'}
    assert status(home)['state']=='interrupted'


def test_real_process_kill_retains_only_completed_tests(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, '''from pathlib import Path
import time
def test_first():
    with open("dispatches", "a") as f: f.write("first\\n")
def test_pending():
    Path("entered").touch()
    while not Path("release").exists(): time.sleep(.01)
    with open("dispatches", "a") as f: f.write("pending\\n")
''')
    home = root / "checkpoint"
    home.mkdir()
    command = [sys.executable, "-m", "pytest", "-q", "-p", "ops.source_verification"]
    output = (root / "first.log").open("wb")
    process = subprocess.Popen(command, cwd=root, env=dict(os.environ, **{CHECKPOINT_ENV: str(home)}), stdout=output, stderr=subprocess.STDOUT)
    try:
        deadline = time.monotonic() + 15
        while not (root / "entered").exists():
            assert process.poll() is None
            assert time.monotonic() < deadline
            time.sleep(.02)
        assert status(home)["ownership_held"] is True
        process.send_signal(signal.SIGKILL)
        assert process.wait(timeout=5) == -signal.SIGKILL
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)
        output.close()
    assert set(_completed(home)) == {"test_sample.py::test_first"}
    assert status(home)["state"] == "interrupted"
    assert status(home)["ownership_held"] is False
    # A torn last append never turns the active test into completed work.
    (home / "attempt-torn.jsonl").write_bytes(b'{"nodeid":"test_sample.py::test_pending"')
    (root / "release").touch()
    second = subprocess.run(command, cwd=root, env=dict(os.environ, **{CHECKPOINT_ENV: str(home)}), capture_output=True, timeout=15)
    assert second.returncode == 0, second.stdout + second.stderr
    assert (root / "dispatches").read_text().splitlines() == ["first", "pending"]
    assert json.loads((home / "summary.json").read_bytes())["reused"] == 1


@pytest.mark.parametrize("phases", [
    [("teardown", "passed")], [("setup", "passed"), ("call", "passed")],
    [("setup", "passed"), ("call", "failed"), ("teardown", "passed")],
    [("setup", "passed"), ("call", "passed"), ("teardown", "failed")],
])
def test_partial_or_failed_outcomes_never_grant_reuse(phases):
    assert not _terminal([{"when": when, "outcome": outcome} for when, outcome in phases])


def test_empty_collection_remains_failure(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, "# deliberately empty\n")
    with pytest.raises(RuntimeError, match="gate failed"):
        run_pytest(root, Path(sys.executable), {"fixture": "empty"})


def test_teardown_failure_is_not_reused_and_skips_remain_visible(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, '''import pytest
from pathlib import Path
@pytest.fixture
def cleanup():
    yield
    assert Path("allow").exists()
def test_retry(cleanup):
    with open("dispatches", "a") as f: f.write("call\\n")
@pytest.mark.skip(reason="explicitly unavailable fixture")
def test_unavailable(): pass
''')
    with pytest.raises(RuntimeError, match="gate failed"):
        run_pytest(root, Path(sys.executable), {"fixture": "teardown"})
    (root / "allow").touch()
    home = run_pytest(root, Path(sys.executable), {"fixture": "teardown"})
    assert (root / "dispatches").read_text().splitlines() == ["call", "call"]
    summary = json.loads((home / "summary.json").read_bytes())
    assert summary["skipped"] == 1
    assert summary["reused"] == 1


def test_forged_summary_does_not_substitute_for_test_outcomes(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, "def test_real(): pass\n")
    home = run_pytest(root, Path(sys.executable), {"fixture": "summary"})
    # Retain the apparently successful summary but remove its outcome evidence.
    for path in home.glob("attempt-*.jsonl"):
        path.write_bytes(b"")
    actual_run = subprocess.run
    monkeypatch.setattr(subprocess, "run", lambda arguments, **kwargs:
        subprocess.CompletedProcess(arguments, 0) if '-m' in arguments and 'pytest' in arguments
        else actual_run(arguments, **kwargs))
    with pytest.raises(RuntimeError, match="incomplete source verification coverage"):
        run_pytest(root, Path(sys.executable), {"fixture": "summary"})


def test_binding_tracks_release_inputs_not_unrelated_journal(tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    source = tmp_path / "code.py"
    source.write_text("value = 1\n")
    subprocess.run(["git", "add", "code.py"], cwd=tmp_path, check=True)
    before = verification_binding(tmp_path, ("code.py",))
    (tmp_path / "journal.md").write_text("An unrelated operator note.\n")
    subprocess.run(["git", "add", "journal.md"], cwd=tmp_path, check=True)
    assert verification_binding(tmp_path, ("code.py",)) == before
    source.write_text("value = 2\n")
    subprocess.run(["git", "add", "code.py"], cwd=tmp_path, check=True)
    assert verification_binding(tmp_path, ("code.py",)) != before


@pytest.mark.parametrize('outcome', ['passed', 'skipped', 'failed'])
def test_native_subtests_are_retained_without_replaying_completed_parent(tmp_path, monkeypatch, outcome):
    pytest.importorskip('_pytest.subtests')
    environment(monkeypatch)
    root = fixture(tmp_path, '''from pathlib import Path
import unittest
class Checks(unittest.TestCase):
    def test_parent(self):
        with open("dispatches", "a") as stream: stream.write("parent\\n")
        for number in (1, 2):
            with self.subTest(number=number):
                if number == 2 and Path("skip").exists(): self.skipTest("explicit unavailable subcase")
                self.assertTrue(number == 1 or Path("allow").exists())
''')
    binding = {'fixture': 'native-subtests-'+outcome}
    if outcome == 'skipped':
        (root/'skip').touch()
    elif outcome == 'passed':
        (root/'allow').touch()
    if outcome == 'failed':
        with pytest.raises(RuntimeError, match='gate failed'):
            run_pytest(root, Path(sys.executable), binding)
        bank = next((root/'.pytest_cache/lattice-source').iterdir())
        assert not _completed(bank), 'a parent with a failed subtest cannot grant reuse'
        failed = json.loads((bank/'summary.json').read_bytes())
        assert failed['subtests'] == {'passed': 1, 'failed': 1, 'skipped': 0}
        (root/'allow').touch()
    home = run_pytest(root, Path(sys.executable), binding)
    completed = _completed(home)
    assert len(completed) == 1
    record = next(iter(completed.values()))
    children = [phase for phase in record['phases'] if phase.get('subtest')]
    assert len(children) == 2
    assert [phase['when'] for phase in record['phases'] if not phase.get('subtest')] == ['setup', 'call', 'teardown']
    summary = json.loads((home/'summary.json').read_bytes())
    assert summary['subtests'] == {'passed': 1 if outcome == 'skipped' else 2,
                                   'skipped': 1 if outcome == 'skipped' else 0, 'failed': 0}
    before = (root/'dispatches').read_bytes()
    run_pytest(root, Path(sys.executable), binding)
    assert (root/'dispatches').read_bytes() == before


def test_subtest_markers_cannot_hide_missing_or_failed_parent_phases():
    setup = {'when': 'setup', 'outcome': 'passed'}
    call = {'when': 'call', 'outcome': 'passed'}
    teardown = {'when': 'teardown', 'outcome': 'passed'}
    child = {'when': 'call', 'outcome': 'passed', 'subtest': True}
    assert _terminal([setup, child, call, teardown])
    for phases in (
        [setup, call, call, teardown],
        [setup, child, teardown],
        [setup, {**child, 'outcome': 'failed'}, call, teardown],
        [setup, {**child, 'when': 'teardown'}, call, teardown],
        [setup, {**child, 'subtest': 'yes'}, call, teardown],
    ):
        assert not _terminal(phases), phases
