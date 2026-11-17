"""Cooperative supported-writer fence for explicitly admitted domains.

The marker selects the existing sealed qualification; it grants no authority.
Old immutable requests keep their domains. Arbitrary owner path substitution
and old programs invoked outside supported entry points are outside this rule.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps
import hashlib
from pathlib import Path
import stat
import sys

from .canonical import strict_json_loads
from .snapshot_index import InventoryLimits, read_bounded_document

MARKER = '.lattice-supported-writers.json'
BOUNDARY = 'all-supported-writers-before-effect'
_PREPARATION = ContextVar('qualified_worker_preparation', default=None)


def _document(path):
    path = Path(path)
    if not path.is_absolute() or path.resolve(strict=True) != path:
        raise OSError('supported writer input redirected')
    raw = read_bounded_document(path, InventoryLimits(document_bytes=4 * 1024 * 1024))
    return {'ref': str(path), 'revision': None, 'sha256': hashlib.sha256(raw).hexdigest()}, strict_json_loads(raw)


def _identity(path, *, file=False):
    path = Path(path)
    if not path.is_absolute() or path.resolve(strict=True) != path:
        raise OSError('supported writer domain redirected')
    info = path.lstat()
    if not (stat.S_ISREG(info.st_mode) if file else stat.S_ISDIR(info.st_mode)):
        raise OSError('supported writer domain kind differs')
    return [info.st_dev, info.st_ino]


def admission(config, *, qualification=None, require_markers=True):
    """Read actual source/origin/domain facts before constructing a controller.

    No lifecycle claim is inferred here. Production lifecycle qualification is
    an independently supplied document consumed by the established H6 gate.
    """
    marker_name = config.get('writer_boundary')
    if marker_name is None:
        return None  # Existing stores and explicit contained cases keep their protocol.
    path = Path(config['closure_qualification'])
    reference, document = _document(path)
    if qualification is not None and qualification != reference:
        raise OSError('supported writer sealed admission differs')
    if document.get('contract_version') != 'LatticeQuiescenceQualification/1.0' or document.get('state') != 'qualified':
        raise OSError('supported writer domain requires independent production admission')
    accounting = document['allocation_accounting']
    boundary = accounting['supported_writers']
    if boundary.get('mutation_boundary') != BOUNDARY or boundary.get('threat_model') != 'cooperative-supported-launchers':
        raise OSError('supported writer contract differs')
    if boundary.get('runtime') != str(Path(sys.prefix).parent.resolve()):
        raise OSError('supported writer runtime origin differs')
    package = Path(__file__).resolve().parent
    if boundary.get('package') != str(package):
        raise OSError('supported writer package origin differs')
    required = {'production_writer_boundary.py', 'backup_operator.py', 'scheduled_settings.py',
                'backup_integrity.py', 'allocation_retirement.py', 'backup_worker.py',
                'launchd_backup.py', 'backup_finalization.py', 'installed_accounting.py'}
    from .installed_accounting import SOURCES
    required.update(name + '.py' for name in SOURCES)
    sources = boundary.get('sources', {})
    if set(sources) != required:
        raise OSError('supported writer source closure incomplete')
    for name, expected in sources.items():
        source = package / name
        if source.resolve(strict=True) != source or hashlib.sha256(source.read_bytes()).hexdigest() != expected:
            raise OSError('supported writer source changed: ' + name)
        loaded = sys.modules.get('lattice.' + name[:-3])
        if loaded is not None and Path(loaded.__file__).resolve() != source:
            raise OSError('supported writer imported origin differs: ' + name)
    config_reference, actual_config = _document(boundary['configuration']['ref'])
    if config_reference != boundary['configuration'] or actual_config != config:
        raise OSError('supported writer exact configuration differs')
    backend = config['backend']
    roots = {'worker_root': Path(config['control_root']), **{k: Path(backend[k]) for k in ('repository', 'control', 'kit')}}
    domain = accounting['domain']
    for key, root in roots.items():
        expected = boundary['paths'][key]
        if expected != {'path': str(root), 'identity': _identity(root)}:
            raise OSError('supported writer domain identity differs: ' + key)
        if key != 'kit' and domain.get(key) != str(root):
            raise OSError('supported writer accounting domain differs: ' + key)
    if domain.get('worker_identity') != _identity(roots['worker_root'] / 'worker.lock', file=True):
        raise OSError('supported worker exclusion identity differs')
    for key in ('repository', 'control'):
        if domain.get(key + '_identity') != _identity(roots[key]):
            raise OSError('supported accounting identity differs: ' + key)
    locations = list(roots.values())
    if any(a == b or a.is_relative_to(b) or b.is_relative_to(a)
           for i, a in enumerate(locations) for b in locations[i + 1:]):
        raise OSError('supported writer domains overlap')
    if Path(marker_name) != roots['worker_root'] / MARKER:
        raise OSError('supported writer configuration marker differs')
    expected_marker = {'qualification': reference}
    if require_markers:
        for root in locations:
            if _document(root / MARKER)[1] != expected_marker:
                raise OSError('supported writer marker admission differs')
    return dict(reference=reference, roots=roots, boundary=boundary)


@contextmanager
def preparation(config, *, qualification=None):
    value = admission(config, qualification=qualification)
    token = _PREPARATION.set(value)
    try:
        yield value
    finally:
        _PREPARATION.reset(token)


def operator_entry(function):
    @wraps(function)
    def call(config_path, *args, **kwargs):
        from .backup_operator import configuration
        _, config = configuration(config_path)
        with preparation(config):
            return function(config_path, *args, **kwargs)
    return call


def resume_entry(function):
    @wraps(function)
    def call(control_root, job_id, *args, **kwargs):
        if not isinstance(job_id, str) or len(job_id) != 32 or any(c not in '0123456789abcdef' for c in job_id):
            raise ValueError('invalid backup job identity')
        root = Path(control_root).expanduser().resolve(strict=True)
        _, request = _document(root / job_id / 'request.json')
        consumer = request.get('consumer') or {}
        config = consumer.get('configuration', {})
        if config.get('control_root') != str(root):
            raise OSError('retained supported worker domain differs')
        with preparation(config, qualification=consumer.get('closure_qualification')):
            return function(control_root, job_id, *args, **kwargs)
    return call


def retained_entry(function):
    @wraps(function)
    def call(home, *args, **kwargs):
        home = Path(home)
        request = _document(home / 'request.json')[1]
        consumer = request.get('consumer') or {}
        config = consumer.get('configuration', {})
        with preparation(config, qualification=consumer.get('closure_qualification')):
            return function(home, *args, **kwargs)
    return call


def before_effect(scopes, route, coverage):
    """A late protected writer registers durably or refuses before its effect."""
    from .protected_recovery import RecoveryCoverage
    if isinstance(coverage, RecoveryCoverage):
        coverage.validate_effect(scopes, route)
    for scope in scopes:
        scope = Path(scope).absolute()
        for root in (scope, *scope.parents):
            marker = root / MARKER
            try:
                marker.lstat()
            except (FileNotFoundError, NotADirectoryError):
                continue
            reference = _document(marker)[1]['qualification']
            if coverage is not None:
                # The actual InstalledQualifier has already validated sources,
                # native admission and live ownership before creating coverage.
                actual_reference, document = _document(reference['ref'])
                if actual_reference != reference or document['allocation_accounting']['domain']['repository'] != str(coverage.repository):
                    raise OSError('supported writer coverage domain differs')
                break  # The existing coverage.begin below persists registration.
            active = _PREPARATION.get()
            if (active is None or active['reference'] != reference
                    or root != active['roots']['worker_root']):
                raise OSError('unmediated supported writer refused before effect: ' + route)
            break  # Qualified worker metadata is accounted by the ordinary job.
