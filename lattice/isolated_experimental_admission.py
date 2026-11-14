"""Explicit contained experiment admission; no production qualification claim.

This module is a proposed candidate seam. It is callable only by the explicit
IsolatedClosureExperiment/1 branch, never the production qualification branch.
It checks local operator records, not cryptographic operator authentication.
"""
import hashlib
from dataclasses import asdict
import importlib.util
import json
import os
from pathlib import Path
import sys
import time

RUNNER_ROOT = Path('/Users/rian/AXISVI/axis/chariots/lattice/dev/maintenance-execution-20261026T023222/ordinary-accounting-repair-20261112T043500/adapter-qualification-runner/guarded-successor')
CONTRACT = 'IsolatedClosureExperiment/1'


def digest(path):
    value=hashlib.sha256()
    with Path(path).open('rb') as stream:
        while block:=stream.read(1024**2):
            value.update(block)
    return value.hexdigest()


def bound(item):
    path=Path(item['ref'])
    if not path.is_absolute() or path.resolve(strict=True)!=path or digest(path)!=item['sha256']:
        raise OSError('experimental input path or bytes differ')
    return path


def private(path, parent):
    if path.resolve(strict=True)!=path or path.parent!=parent:
        raise OSError('experimental path escapes exact contained namespace')
    info=path.stat()
    if info.st_uid!=os.getuid() or info.st_mode & 0o077:
        raise OSError('experimental directory must be private and owned')


def validate_experiment(dependencies, reference, value):
    from .launchd_closure import LaunchdClosureProvider, DarwinClosureVerifier
    if not isinstance(dependencies.provider,LaunchdClosureProvider) or not isinstance(dependencies.verifier,DarwinClosureVerifier):
        raise OSError('experimental admission requires actual supported closure implementations')
    if (value.get('contract_version')!=CONTRACT or value.get('state')!='experimental-unqualified'
            or value.get('production_qualified') is not False
            or value.get('scope')!='contained-qualification-cases-only'
            or reference!=dependencies.qualification):
        raise OSError('explicit unqualified experimental admission required')
    run_path=bound(value['run']);run=run_path.parent
    private(run,RUNNER_ROOT)
    if not run.name.startswith('run-') or run_path.name!='run.json':
        raise OSError('exact experimental run required')
    d=json.loads(run_path.read_bytes())
    if d.get('run_home')!=str(run) or d.get('admission_mode')!='isolated-experimental-v1' or d.get('uid')!=os.getuid():
        raise OSError('run is not an explicit contained experiment')
    case_path=bound(value['case']);case=case_path.parent
    private(case,run/'cases')
    if case_path.name!='case.json' or Path(reference['ref'])!=case/'experimental-admission.json':
        raise OSError('exact experiment case/admission required')
    if (Path(dependencies.provider.home).parent!=case/'jobs'
            or Path(dependencies.verifier.home)!=Path(dependencies.provider.home)
            or dependencies.provider.identity==dependencies.verifier.identity):
        raise OSError('supported independent closure owners must belong to this fixture')
    job=Path(dependencies.provider.home)
    private(job,case/'jobs')
    if sys.platform!='darwin' or Path(sys.executable).resolve()!=Path(d['python_executable']).resolve():
        raise OSError('experimental platform/interpreter differs')
    bound(d['python']);bound(d['restic'])
    if value['acceptance']!=d['acceptance'] or value['bounds']!=d['bounds']:
        raise OSError('experimental acceptance/bounds differ')
    bound(value['acceptance']);bound(value['bootstrap_exception_ref'])
    # Load only the bound mechanics module, after validating every mechanics
    # byte. This reuses its exact policy/readiness checks; no monkeypatching of
    # production providers, observations, outcomes or success readers occurs.
    for name,item in d['mechanics'].items():
        path=run/'mechanics'/name
        if digest(path)!=item['sha256']:
            raise OSError('experimental mechanics changed')
    spec=importlib.util.spec_from_file_location('_bound_isolated_mechanics',run/'mechanics/common.py')
    common=importlib.util.module_from_spec(spec);spec.loader.exec_module(common)
    acceptance=common.read(bound(value['acceptance']))
    common.validate_approval(acceptance,d)
    if value['bootstrap_exception_ref']!=acceptance.get('bootstrap_exception_ref'):
        raise OSError('owner bootstrap exception differs')
    if common.expected_config(Path('/ISOLATED-CASE'))!=d['configuration_policy'] or d['bounds']!=common.BOUNDS:
        raise OSError('experimental configuration/containment policy differs')
    if set(d['mechanics'])!={'common.py','runner.py','roles.py','instrument.py','oracles.py'}:
        raise OSError('experimental mechanics incomplete')
    actual={str(p.relative_to(run/'runtime')):digest(p) for p in (run/'runtime').rglob('*') if p.is_file()}
    if actual!=d['runtime'] or Path(__file__).resolve()!=run/'runtime/lattice/isolated_experimental_admission.py':
        raise OSError('experimental full effective runtime differs')
    for relative,item in d['sources'].items():
        if actual.get('lattice/'+relative)!=item['sha256']:
            raise OSError('effective experimental source differs from accepted assembly')
    common.check_dependencies(d['dependencies'])
    common.check_ref(value['configuration'])
    if Path(value['configuration']['ref'])!=case/'fixture-config.json':
        raise OSError('experimental configuration not in exact fixture')
    config=common.fixture_config(case)
    c=common.read(case/'case.json')
    if c.get('name')!=case.name or case.name not in d['cases'] or c.get('run_sha256')!=digest(run_path):
        raise OSError('experimental case binding differs')
    if not time.monotonic()<common.read(run/'clock.json')['deadline']:
        raise OSError('experimental total deadline expired')
    stage='recover' if (case/'recover-request.json').exists() else 'execute'
    ready=common.guardian_ready(case,stage)
    if not (case/(stage+'-readiness-accepted.json')).exists():
        raise OSError('experimental guardian not accepted before dispatch')
    request=common.read(job/'request.json')
    from .backup_worker import WorkerLimits
    from .snapshot_capture import CaptureLimits
    from .snapshot_index import InventoryLimits
    from .snapshot_repository import RepositoryLimits
    if (request.get('source')!=config['source'] or request.get('limits')!=asdict(WorkerLimits(**config['worker_limits']))
            or request.get('capture_limits')!=asdict(CaptureLimits(**config['capture_limits']))
            or request.get('row_limits')!=asdict(InventoryLimits(**config['row_limits']))):
        raise OSError('experimental application request differs from exact fixture policy')
    for key in ('repository','kit','control','kind','limits'):
        expected=asdict(RepositoryLimits(**config['backend']['limits'])) if key=='limits' else config['backend'][key]
        if request['backend'].get(key)!=expected:
            raise OSError('experimental backend path/policy differs')
    if Path(reference['ref']).resolve()!=case/'experimental-admission.json' or digest(reference['ref'])!=reference['sha256']:
        raise OSError('experimental admission bytes changed')
    return reference
