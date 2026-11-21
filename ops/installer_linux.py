"""Explicit source/venv predecessor for the native maintenance transaction.

This backend owns service controls only. Database capture, admission, migration,
accepted-write refusal and restore remain in install.py and its native helpers.
No backup schedule is installed, replaced or represented as qualified here.
"""
from __future__ import annotations

import base64
import hashlib
import json
from pathlib import Path
import re

from ops.systemd_service import Refused, UserService

MODE = 'linux-service-only'
CONTRACT = 'LatticeMaintenanceRecord/3.0'
CONFIG_FIELDS = {'data_root', 'axisvi_root', 'log_root', 'unit', 'source_root',
                 'source_python', 'source_unit_sha256', 'port'}


def literal(value):
    # systemd.service(5): $, %, whitespace and quoting have native semantics.
    # This bounded host interface accepts literal Linux paths, not shell input.
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9_./:@+,-]+', value):
        raise ValueError('Linux deployment value requires a literal unquoted token')
    return value


def configuration(value):
    if not isinstance(value, dict) or set(value) != CONFIG_FIELDS:
        raise ValueError('Linux deployment requires the exact configuration fields')
    result = dict(value)
    for key in ('data_root', 'axisvi_root', 'log_root', 'source_root', 'source_python'):
        path = Path(literal(result[key]))
        if not path.is_absolute() or '..' in path.parts:
            raise ValueError('Linux deployment paths must be absolute and normalized')
    if not re.fullmatch(r'[A-Za-z0-9_-]+\.service', result['unit']):
        raise ValueError('Linux deployment requires one literal user service')
    if not re.fullmatch(r'[0-9a-f]{64}', result['source_unit_sha256']):
        raise ValueError('Linux source unit requires its exact SHA-256')
    if type(result['port']) is not int or not 1 <= result['port'] <= 65535:
        raise ValueError('Linux deployment port is invalid')
    if Path(result['data_root']) == Path(result['source_root']):
        raise ValueError('mutable data cannot be the predecessor source root')
    return result


def configure(i, path):
    if i.sys.platform != 'linux':
        raise RuntimeError('Linux publication requires Linux')
    path = path.expanduser().absolute()
    value = configuration(json.loads(path.read_bytes()))
    i.LINUX_DEPLOYMENT = value
    i.LINUX_DEPLOYMENT_PATH = path
    i.DEFAULT_DATA_ROOT = Path(value['data_root'])
    i.AXISVI_ROOT = Path(value['axisvi_root'])
    i.LOG_ROOT = Path(value['log_root'])
    i.RUNTIME_ROOT = i.DEFAULT_DATA_ROOT / 'runtime'
    i.VERSIONS_ROOT = i.RUNTIME_ROOT / 'versions'
    i.CURRENT_LINK = i.RUNTIME_ROOT / 'current'
    i.PREVIOUS_LINK = i.RUNTIME_ROOT / 'previous'
    from lattice.outport import resolve_lattice_service
    if resolve_lattice_service(i.AXISVI_ROOT).port != value['port']:
        raise Refused('Linux deployment port differs from the native service resolver')


def service(config):
    return UserService(config['unit'])


def source_binding(i, config):
    from lattice.runtime_attestation import tree_inventory
    root, python = Path(config['source_root']), Path(config['source_python'])
    about = (root / 'lattice/__about__.py').read_bytes()
    match = i.VERSION_PATTERN.search(about)
    if match is None:
        raise Refused('predecessor source has no static version')
    return dict(kind='source-venv', root=str(root), python=str(python),
                python_sha256=i.exact_sha256(python),
                package=tree_inventory(root / 'lattice'),
                version=match.group(1).decode('ascii'), runtime_id='source')


def verify_running_source(config, observed):
    """Bind the observed process without printing unrelated environment values."""
    proc = Path('/proc') / str(observed.pid)
    command = (proc / 'cmdline').read_bytes().split(b'\0')
    if command and command[-1] == b'':
        command.pop()
    expected = [config['source_python'], '-m', 'lattice.cli', 'serve', '--port', str(config['port'])]
    environment = dict(entry.split(b'=', 1) for entry in (proc / 'environ').read_bytes().split(b'\0') if b'=' in entry)
    if (command != [part.encode() for part in expected]
            or (proc / 'cwd').resolve(strict=True) != Path(config['source_root'])
            or (proc / 'exe').resolve(strict=True) != Path(config['source_python']).resolve(strict=True)
            or environment.get(b'LATTICE_DATA_DIR') != config['data_root'].encode()
            or environment.get(b'LATTICE_HOST') != b'127.0.0.1'
            or environment.get(b'LATTICE_RUNTIME_ID', b'source') != b'source'):
        raise Refused('observed source service does not match the explicit predecessor')
    return environment.get(b'LATTICE_PROVIDER_EXECUTION_SECONDS', b'900').decode('ascii')


def capture(i, *, previous=None):
    config = configuration(i.LINUX_DEPLOYMENT)
    host = service(config)
    observed = host.capture()
    current = i._symlink_target(i.CURRENT_LINK)
    if previous is not None:
        retained = previous.linux
        validate_state(retained)
        if retained['config'] != config:
            raise Refused('Linux deployment configuration changed')
        predecessor = retained['predecessor']
        if predecessor['kind'] == 'source-venv' and source_binding(i, config) != predecessor:
            raise Refused('predecessor source bytes changed')
        duration = retained['provider_execution_seconds']
    elif current is None:
        if hashlib.sha256(observed.definition).hexdigest() != config['source_unit_sha256']:
            raise Refused('source service definition differs from explicit predecessor')
        if (observed.active, observed.substate) != ('active', 'running'):
            raise Refused('initial source adoption requires the actual running predecessor')
        predecessor = source_binding(i, config)
        duration = i.provider_execution_seconds_argument(verify_running_source(config, observed))
    else:
        raise Refused('managed Linux successor adoption needs its retained publication configuration')
    if host.capture() != observed:
        raise Refused('service changed during predecessor binding')
    state = dict(config=config, predecessor=predecessor,
                 unit_file=i._encode_file_state(i.FileState(observed.definition, observed.mode)),
                 enabled=observed.enabled, provider_execution_seconds=duration)
    return i.PublicationState(current, i._symlink_target(i.PREVIOUS_LINK), i._file_state(i.SHIM),
                              None, None, observed.active == 'active', False, MODE, None, state)


def validate_state(value):
    if not isinstance(value, dict) or set(value) != {'config', 'predecessor', 'unit_file', 'enabled', 'provider_execution_seconds'}:
        raise Refused('Linux publication lacks exact retained controls')
    configuration(value['config'])
    if value['enabled'] not in ('enabled', 'disabled'):
        raise Refused('unsupported retained enablement')
    unit = value['unit_file']
    if (not isinstance(unit, dict) or set(unit) != {'content_b64', 'mode'}
            or type(unit['mode']) is not int or unit['mode'] & ~0o777):
        raise Refused('invalid retained unit file')
    raw = base64.b64decode(unit['content_b64'], validate=True)
    if not raw or len(raw) > 65536:
        raise Refused('invalid retained unit size')
    prior = value['predecessor']
    if (not isinstance(prior, dict) or prior.get('kind') != 'source-venv'
            or set(prior) != {'kind', 'root', 'python', 'python_sha256', 'package', 'version', 'runtime_id'}
            or prior['root'] != value['config']['source_root']
            or prior['python'] != value['config']['source_python']
            or prior['runtime_id'] != 'source'
            or not re.fullmatch(r'\d+\.\d+\.\d+', prior['version'])
            or not re.fullmatch(r'[0-9a-f]{64}', prior['python_sha256'])
            or not isinstance(prior['package'], list) or not prior['package']):
        raise Refused('invalid source predecessor binding')
    if hashlib.sha256(raw).hexdigest() != value['config']['source_unit_sha256']:
        raise Refused('retained source definition is not the declared predecessor')


def verify(i, prior):
    validate_state(prior.linux)
    if configuration(i.LINUX_DEPLOYMENT) != prior.linux['config']:
        raise Refused('Linux deployment differs from retained configuration')
    i.provider_execution_seconds_argument(prior.linux['provider_execution_seconds'])
    if source_binding(i, prior.linux['config']) != prior.linux['predecessor']:
        raise Refused('source predecessor bytes changed; restore refused')


def render(i, target, prior, duration):
    config = prior.linux['config']
    env = dict(AXISVI_ROOT=str(i.AXISVI_ROOT), LATTICE_DATA_DIR=str(i.DEFAULT_DATA_ROOT),
               LATTICE_RUNTIME_ID=target.name, LATTICE_HOST='127.0.0.1',
               LATTICE_PROVIDER_EXECUTION_SECONDS=i.provider_execution_seconds_argument(duration),
               OUTPORT_BIN=str(i.required_binary('outport')), PATH=i.runtime_path(),
               PYTHONDONTWRITEBYTECODE='1')
    for value in [str(target), str(i.LOG_ROOT), *env.values()]:
        literal(value)
    return ('[Unit]\nDescription=Lattice cloud execution service\nStartLimitIntervalSec=120\nStartLimitBurst=5\n'
            '[Service]\nType=simple\nWorkingDirectory=' + str(target) + '\n'
            'ExecStart=' + str(target / '.venv/bin/lattice') + ' serve --port=' + str(config['port'])
            + ' --log-directory=' + str(i.LOG_ROOT) + '\n'
            + ''.join('Environment=' + key + '=' + value + '\n' for key, value in env.items())
            + 'UMask=0077\nNoNewPrivileges=yes\nRestart=on-failure\nRestartSec=5\n'
            'TimeoutStopSec=90\nKillMode=control-group\n[Install]\nWantedBy=default.target\n').encode()


def retained_definitions(i, prior):
    original = i._decode_file_state(prior.linux['unit_file'])
    definitions = {(original.content, original.mode)}
    record = i.read_maintenance_record()
    if record is not None:
        if record['prior'] != i.encode_publication_state(prior):
            raise Refused('Linux service transaction predecessor differs')
        candidate = record.get('linux_candidate_unit')
        if candidate is not None:
            value = i._decode_file_state(candidate)
            definitions.add((value.content, value.mode))
    return definitions


def stop(i, prior):
    verify(i, prior)
    host = service(prior.linux['config'])
    observed = host.reconcile_definition(retained_definitions(i, prior), enabled=prior.linux['enabled'])
    if (observed.active, observed.substate, observed.pid) == ('inactive', 'dead', 0):
        if not host.group_empty(observed.cgroup):
            raise Refused('stopped service retains descendants')
        return observed
    return host.quiesce(observed)


def replace_stopped(i, prior, definition):
    host = service(prior.linux['config'])
    stopped = host.capture()
    if ((stopped.active, stopped.substate, stopped.pid) != ('inactive', 'dead', 0)
            or not host.group_empty(stopped.cgroup)
            or (stopped.definition, stopped.mode) not in retained_definitions(i, prior)
            or stopped.enabled != prior.linux['enabled']):
        raise Refused('unit replacement requires the retained empty boundary')
    i.write_atomic(host.path, definition.content, mode=definition.mode)
    return host.reconcile_definition({(definition.content, definition.mode)}, enabled=stopped.enabled)


def publish(i, target, prior, duration):
    verify(i, prior)
    record = i.read_maintenance_record()
    if record is None or record['phase'] != 'launching' or record['target'] != str(target):
        raise Refused('Linux publication requires the native launching transaction')
    candidate = i.FileState(render(i, target, prior, duration), 0o644)
    encoded = i._encode_file_state(candidate)
    if record.get('linux_candidate_unit', encoded) != encoded:
        raise Refused('candidate unit differs from retained publication input')
    record['linux_candidate_unit'] = encoded
    i.write_atomic(i.maintenance_record_path(), json.dumps(record, sort_keys=True).encode(), mode=0o600)
    i.LOG_ROOT.mkdir(parents=True, exist_ok=True, mode=0o700)
    stopped = replace_stopped(i, prior, candidate)
    service(prior.linux['config']).start(stopped)


def restore(i, prior):
    verify(i, prior)
    stop(i, prior)
    # Selectors are restored only after all processes using the candidate stop.
    i._restore_symlink(i.CURRENT_LINK, prior.current_target)
    i._restore_symlink(i.PREVIOUS_LINK, prior.previous_target)
    i._restore_file(i.SHIM, prior.shim)
    stopped = replace_stopped(i, prior, i._decode_file_state(prior.linux['unit_file']))
    if prior.service_loaded:
        service(prior.linux['config']).start(stopped)


def ready(i, prior, **kwargs):
    verify(i, prior)
    identity = prior.linux['predecessor']
    i.verify_live_service(identity['runtime_id'], identity['version'], **kwargs)


def recovery_entrypoint(i):
    paths = [Path(i.__file__).resolve(), Path(__file__).resolve(),
             Path(__file__).with_name('systemd_service.py'),
             Path(__file__).with_name('installer_local_rollback.py'),
             Path(__file__).with_name('installer_local_adoption.py')]
    path = i.LINUX_DEPLOYMENT_PATH
    if path is None:
        raise Refused('Linux recovery requires its explicit configuration path')
    return dict(kind='canonical-linux-installer', source_revision=i.git_revision(i.SOURCE_ROOT),
                command=[str(i.source_python()), '-B', str(paths[0]), '--linux-deployment', str(path), '--recover'],
                installer_files={str(p): i.exact_sha256(p) for p in [*paths, path]})
