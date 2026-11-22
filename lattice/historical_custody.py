"""Resolve retired filesystem addresses through explicitly retained local custody.

Aliases live outside backup generations. They select one exact validated native
snapshot; they neither confer retirement permission nor change legacy clocks.
"""
from __future__ import annotations

from contextlib import contextmanager, ExitStack
from dataclasses import dataclass
import importlib.util
import re
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess

from .canonical import strict_json_loads, validate_generated_object_envelope

CUSTODY_ADDRESS_V2 = "LatticeHistoricalAddress/2.0"
CUSTODY_ALIAS_SCHEMA = "lattice-historical-address"
MAX_ARCHIVE_HEADER = 1024 * 1024
SHA256 = re.compile(r"[0-9a-f]{64}")


def _exact(path):
    path = Path(path).expanduser().absolute()
    if path.resolve() != path:
        raise OSError('redirected historical custody path: ' + str(path))
    return path


def _digest(path):
    with _exact(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def _document(path):
    path = _exact(path)
    if not path.is_file() or path.stat().st_size > 16 * 1024**2:
        raise OSError('historical custody metadata missing or oversized: ' + str(path))
    from .canonical import strict_json_loads
    return strict_json_loads(path.read_bytes())


def alias_path(backups, address):
    address = Path(address).expanduser().absolute()
    return Path(backups).absolute().parent / 'acceptance' / 'historical-custody' / 'addresses' / (hashlib.sha256(os.fsencode(address)).hexdigest() + '.json')



@dataclass(frozen=True)
class ArchiveAddress:
    """A retained original address, selected receipt and reader code identity."""

    original_address: Path
    receipt_ref: Path
    receipt_sha256: str
    reader_sha256: str
    snapshot_sha256: str


def read_archive_address(backups, address) -> ArchiveAddress | None:
    """Read the additive custody alias without loading an archive backend."""
    backups, address = _exact(backups), _exact(address)
    if address.parent != backups:
        raise OSError('archive address is outside its original backups directory')
    path = _exact(alias_path(backups, address))
    if not path.exists():
        return None
    value = _document(path)
    if not isinstance(value, dict):
        raise OSError('historical address binding is malformed')
    if value.get('contract_version') == 'LatticeHistoricalAddress/1.0':
        return None  # Frozen aliases remain owned by read_alias/restore_scope.
    return _parse_archive_address(backups, address, value)


def _parse_archive_address(backups, address, value):
    if address.parent != backups:
        raise OSError('archive address is outside its original backups directory')
    if set(value) != {'contract_version', 'original_address', 'receipt_ref', 'receipt_sha256',
                      'reader_sha256', 'snapshot_sha256', 'generated_object'}:
        raise OSError('historical archive address fields differ')
    if value['contract_version'] != CUSTODY_ADDRESS_V2 or value['original_address'] != str(address):
        raise OSError('historical archive address binding differs')
    for name in ('receipt_sha256', 'reader_sha256', 'snapshot_sha256'):
        if not isinstance(value[name], str) or not SHA256.fullmatch(value[name]):
            raise OSError('historical archive address SHA-256 differs: ' + name)
    ref = value['receipt_ref']
    if not isinstance(ref, str) or not ref or '\x00' in ref:
        raise OSError('historical archive receipt reference is malformed')
    receipt = Path(ref)
    if not receipt.is_absolute() or str(receipt) != ref or _exact(receipt) != receipt:
        raise OSError('historical archive receipt requires its exact local address')
    if not re.fullmatch(r'[0-9a-f]{64}\.json', receipt.name):
        raise OSError('historical archive receipt requires its canonical JSON address')

    envelope = value['generated_object']
    validate_generated_object_envelope(envelope)
    sources = [
        {'ref': 'custody:receipt/' + receipt.stem, 'revision': None, 'sha256': value['receipt_sha256']},
        {'ref': 'custody:archive-reader', 'revision': None, 'sha256': value['reader_sha256']},
        {'ref': 'lattice:original-snapshot/' + address.name, 'revision': None, 'sha256': value['snapshot_sha256']},
    ]
    if (envelope['kind'] != CUSTODY_ALIAS_SCHEMA or envelope['role'] != 'canonical'
            or envelope['schema'] != {'name': CUSTODY_ALIAS_SCHEMA, 'version': 2}
            or envelope['subject'] != str(address) or envelope['sources'] != sources):
        raise OSError('historical archive address envelope binding differs')
    return ArchiveAddress(address, receipt, value['receipt_sha256'], value['reader_sha256'], value['snapshot_sha256'])


@contextmanager
def archive_address_scope(
    backups, address, *, open_archive, reader_sha256, authorized_scope, lease_fds=(), expected_source=None,
):
    """Open the configured D reader and independently bind the original header.

    The caller supplies an installed, verified reader closure and operation
    authority. The alias selects a receipt but cannot select code, credentials,
    a repository or inherited reservation. The yielded session remains owned
    by custody and must run the caller's recovery inside this context.
    """
    address = _exact(address)
    if address.exists():
        raise OSError('the original local generation still owns this address')
    selected = read_archive_address(backups, address)
    if selected is None:
        raise OSError('historical address has no typed custody receipt')
    if reader_sha256 != selected.reader_sha256:
        raise OSError('historical archive reader closure differs')
    with open_archive(selected.receipt_ref, selected.receipt_sha256,
                      authorized_scope=authorized_scope, lease_fds=lease_fds) as archive:
        if archive.original_root != address or archive.receipt_digest != selected.receipt_sha256:
            raise OSError('historical archive session differs from its original address or receipt')
        # Bind actual original bytes before giving any application code access.
        # The caller's native authorized_scope and lease remain unchanged.
        raw = bytearray()
        with archive.open_member('snapshot.json') as stream:
            while True:
                bound = min(65536, MAX_ARCHIVE_HEADER + 1 - len(raw))
                block = stream.read(bound)
                if not isinstance(block, bytes) or len(block) > bound:
                    raise OSError('historical archive returned an invalid binary header stream')
                if not block:
                    break
                raw.extend(block)
                if len(raw) > MAX_ARCHIVE_HEADER:
                    raise OSError('historical archive snapshot header exceeds its read limit')
        if hashlib.sha256(raw).hexdigest() != selected.snapshot_sha256:
            raise OSError('historical archive original snapshot bytes differ')
        header = strict_json_loads(bytes(raw))
        if not isinstance(header, dict) or header.get('contract_version') != 'LatticeBackup/4.0':
            raise OSError('typed custody archive must contain the original Backup/4 header')
        if expected_source is not None and header.get('source_data_root') != str(expected_source.resolve()):
            raise OSError('historical archive snapshot source differs: ' + str(address))
        yield archive, header


def _archive_reader_unavailable(address):
    return OSError('an installed custody archive reader is required for ' + str(address))


def read_alias(backups, address):
    address = _exact(address)
    path = _exact(alias_path(backups, address))
    if not path.exists():
        return None
    value = _document(path)
    if value.get('contract_version') == CUSTODY_ADDRESS_V2:
        _parse_archive_address(_exact(backups), address, value)
        raise _archive_reader_unavailable(address)
    if (value.get('contract_version') != 'LatticeHistoricalAddress/1.0'
            or value.get('original_address') != str(address)
            or address.parent != _exact(backups)):
        raise OSError('historical address binding differs')
    bindings = value['bindings']
    for binding in bindings.values():
        if _digest(binding['ref']) != binding['sha256']:
            raise OSError('historical custody binding drift: ' + binding['ref'])
    credential = _exact(bindings['password_file']['ref'])
    if stat.S_IMODE(credential.stat().st_mode) != 0o600 or credential.stat().st_nlink != 1:
        raise OSError('historical custody credential must be a private unaliased file')
    work = _exact(value['operation'])
    for name in ('plan', 'inventory', 'archive', 'validation'):
        if Path(bindings[name]['ref']) != work / (name + '.json'):
            raise OSError('historical custody operation member differs')
    plan, archive, report, header = (_document(bindings[name]['ref']) for name in ('plan', 'archive', 'validation', 'manifest'))
    plan_hash = bindings['plan']['sha256']
    if (plan['source'] != str(address) or archive['source'] != str(address)
            or report['source'] != str(address)
            or archive['repository'] != plan['repository'] or report['repository'] != plan['repository']
            or report['snapshot'] != archive['snapshot']
            or archive['plan_sha256'] != plan_hash or report['plan_sha256'] != plan_hash
            or archive['inventory_sha256'] != bindings['inventory']['sha256']
            or report['inventory_sha256'] != bindings['inventory']['sha256']
            or report['archive_sha256'] != bindings['archive']['sha256']
            or report.get('original_retirement_authorized') is not False
            or bindings['helper'] not in plan['code'] or bindings['python'] != plan['python']
            or bindings['manifest']['sha256'] != plan['manifest']['sha256']
            or header['contract_version'] != 'LatticeBackup/4.0'):
        raise OSError('historical replacement receipt differs')
    env = report.get('generated_object', {})
    if (env.get('role') != 'attestation' or env.get('result') != 'pass'
            or env.get('binding') != {'artifact_id': plan['generated_object']['artifact_id'], 'sha256': plan_hash}):
        raise OSError('historical replacement attestation differs')
    # Native recovery loads and checks the full producer/Python/repository
    # closure again before mutation. No code or key is recovered from source.
    for binding in (plan['repository_config'], plan['restic'], plan['python'], *plan['code']):
        if _digest(binding['ref']) != binding['sha256']:
            raise OSError('historical recovery dependency drift: ' + binding['ref'])
    for binding in value['repository_keys']:
        if Path(binding['ref']).parent != Path(plan['repository']) / 'keys' or _digest(binding['ref']) != binding['sha256']:
            raise OSError('historical repository key unavailable or changed')
    if not value['repository_keys']:
        raise OSError('historical repository key unavailable')
    return value


def archived_candidates(*, backups, source, verified_local_paths, allow_typed_archive=False):
    backups = _exact(backups)
    directory = _exact(backups.parent / 'acceptance' / 'historical-custody' / 'addresses')
    if not directory.exists():
        return []
    found = []
    members = []
    for path in sorted(directory.iterdir()):
        # snapshot_evidence.atomic_json uses exactly this writer-specific form.
        # A redirected or unrelated temporary still fails closed.
        if re.fullmatch(r'\.[0-9a-f]{64}\.json\.[0-9a-f]{32}\.tmp', path.name) and path.is_file() and not path.is_symlink() and path.stat().st_nlink == 1:
            continue
        members.append(path)
    for count, path in enumerate(members):
        if count >= 1024 or path.suffix != '.json':
            raise OSError('unsupported historical address collection')
        value = _document(path)
        address = Path(value['original_address'])
        if path != alias_path(backups, address):
            raise OSError('historical alias filename differs')
        if value.get('contract_version') == CUSTODY_ADDRESS_V2:
            selected = _parse_archive_address(backups, _exact(address), value)
            # Only a candidate verified by this discovery can stand for this address.
            if str(address) in verified_local_paths:
                continue
            if not allow_typed_archive:
                raise _archive_reader_unavailable(address)
            # Backup/4 has no comparable clock. Count the alias in selection,
            # then let the commissioned restore verify its source and contents.
            found.append({'path': str(address), 'sealed_epoch': None, 'archive_address': selected})
            continue
        value = read_alias(backups, address)
        if address.exists():
            continue  # The ordinary loose candidate owns this address until retirement.
        header = _document(value['bindings']['manifest']['ref'])
        if header.get('source_data_root') != str(Path(source).resolve()):
            raise OSError('historical snapshot source differs: ' + str(address))
        found.append({'path': str(address), 'artifact_id': header['generated_object']['artifact_id'],
                      'sealed_at': header['generated_object']['generated_at'], 'sealed_epoch': None,
                      'seal_clock_status': 'legacy-unknown', 'age_basis': 'legacy local timestamp; epoch/timezone unknown'})
    return found


def resolve(backups, address, destination, *, reservation_fd=None, destination_reservation_fd=None):
    """Materialize behind the existing CLI; retain raw work for restart/diagnosis."""
    address = _exact(address)
    if address.exists():
        return address
    value = read_alias(backups, address)
    if value is None:
        return address  # Ordinary missing-path error remains the native reader's.
    destination = _exact(destination)
    work = Path(value['operation'])
    bindings = value['bindings']
    raw = destination.with_name('.' + destination.name + '.historical-raw')
    for protected in (address, work, Path(_document(bindings['plan']['ref'])['repository']), Path(backups)):
        for target in (destination, raw):
            if target == protected or target.is_relative_to(protected) or protected.is_relative_to(target):
                raise OSError('historical restore destination intersects protected state')
    retain_payload_intent(value, destination, raw)
    environment = {k: v for k, v in os.environ.items() if not k.startswith('RESTIC_')}
    environment['RESTIC_PASSWORD_FILE'] = bindings['password_file']['ref']
    command = [bindings['python']['ref'], '-I', '-B', bindings['helper']['ref'], 'recover',
               '--work', str(work), '--plan-sha256', bindings['plan']['sha256'], '--target', str(raw)]
    # The retained helper holds native operation/reservation descriptors through
    # its children and verifies exact snapshot/readback before returning.
    if reservation_fd is not None:
        command += ['--reservation-fd', str(reservation_fd)]
    descriptors = () if reservation_fd is None else (reservation_fd,)
    if destination_reservation_fd is not None:
        # The original plan/helper stays byte-bound. This bridge adds the other
        # volume's lease to its existing native-child inheritance, then invokes
        # its unchanged main/admission path with the operation-volume lease.
        command = [bindings['python']['ref'], '-I', '-B', '-c', RECOVERY_BRIDGE,
                   str(destination_reservation_fd), *command[3:]]
        descriptors += (destination_reservation_fd,)
    result = subprocess.run(command, env=environment, capture_output=True, text=True,
                            pass_fds=descriptors)
    if result.returncode:
        raise OSError('historical custody recovery failed; retained operation ' + str(work) + ': ' + result.stderr[-1000:])
    recovered = json.loads(result.stdout)
    materialized = raw / address.relative_to('/')
    if recovered.get('original_address') != str(address) or recovered.get('materialized_generation') != str(materialized):
        raise OSError('historical materialization address differs')
    return _exact(materialized)


def retain_payload_intent(value, destination, raw):
    """Classify regenerable copies before creation; retain failed evidence.

    This sidecar never grants deletion authority. Repeated restoration must
    match its exact archive and destination instead of replacing foreign work.
    """
    plan = _document(value['bindings']['plan']['ref'])
    archive = _document(value['bindings']['archive']['ref'])
    path = _exact(destination.with_name('.'+destination.name+'.historical-payloads.json'))
    body = {'contract_version': 'LatticeHistoricalPayloadIntent/1.0',
            'plan': value['bindings']['plan'], 'archive': value['bindings']['archive'],
            'snapshot': archive['snapshot'], 'original_address': value['original_address'],
            'raw': str(raw), 'destination': str(destination),
            'classification': 'disposable-at-creation',
            'regenerate': ['lattice', 'restore', value['original_address'], '--to', 'NEW_DESTINATION'],
            'release_condition': 'successful installed original-address qualification, independent bytes/SQLite comparison, retained metadata and consumer exclusions; parent exact paths only',
            'failure_policy': 'keep partial, failed, surprising or unique output; no automatic cleanup'}
    if path.exists():
        if {k:v for k,v in _document(path).items() if k != 'generated_object'} != body:
            raise OSError('historical payload intent differs')
        return
    storage = [b for b in plan['code'] if b['ref'].endswith('/storage/storage.py')]
    if len(storage) != 1:
        raise OSError('one exact retained volume lease helper required')
    from .canonical import generated_object
    body['generated_object'] = generated_object(kind='historical-payload-intent',
            schema_name='historical-payload-intent', subject=str(destination),
            sources=[value['bindings']['plan'], value['bindings']['archive']])
    _capacity(storage[0]).atomic_json(path, body)


# The thunk is part of the delivered resolver bytes, not a replacement for the
# frozen producer. Its extra descriptor reaches every original native child.
RECOVERY_BRIDGE = r"""
import importlib.util, json, os, stat, sys
from pathlib import Path
fd, helper = int(sys.argv[1]), sys.argv[2]
spec = importlib.util.spec_from_file_location('_retained_historical_recovery', helper)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
sys.argv = [helper, *sys.argv[3:]]
work = Path(sys.argv[sys.argv.index('--work') + 1])
target = Path(sys.argv[sys.argv.index('--target') + 1])
plan = module.load(work, require_source=False)
ancestor = target
while not ancestor.exists():
    ancestor = ancestor.parent
info = os.fstat(fd)
saved = json.loads(os.pread(fd, 65536, 0))
if (not stat.S_ISREG(info.st_mode) or saved['volume'] != ancestor.stat().st_dev
        or saved['plannedBytes'] != plan['peak_incremental_bytes']
        or saved['reserveBytes'] != plan['reserve_bytes']
        or saved['owner'] != 'lattice-history-cli-destination:' + module.ev.sha256(work/'plan.json')):
    raise ValueError('destination CLI reservation differs')
module.native._DISK_FDS = (*module.native._DISK_FDS, fd)
module.main()
"""


def _volume(path):
    while not path.exists():
        path = path.parent
    return path.stat().st_dev


@contextmanager
def restore_scope(backups, address, destination):
    """Retain operation AND destination capacity through final CLI publication.

    Same volume: one original peak lease, borrowed by the frozen helper. Other
    volume: keep that unchanged admission and add one destination peak lease.
    These are separate physical capacity domains, never two charges on one.
    """
    address, destination = _exact(address), _exact(destination)
    if address.exists():
        yield address
        return
    value = read_alias(backups, address)
    if value is None:
        yield address
        return
    work = _exact(value['operation'])
    plan = _document(value['bindings']['plan']['ref'])
    storage = [b for b in plan['code'] if b['ref'].endswith('/storage/storage.py')]
    if len(storage) != 1:
        raise OSError('one exact retained volume lease helper required')
    capacity = _capacity(storage[0])
    owner = value['bindings']['plan']['sha256']
    with ExitStack() as leases:
        operation_fd = leases.enter_context(capacity.reservation(work, plan['peak_incremental_bytes'],
                owner='lattice-history-cli:'+owner, reserve_bytes=plan['reserve_bytes']))
        destination_fd = None
        if _volume(destination) != _volume(work):
            destination_fd = leases.enter_context(capacity.reservation(destination, plan['peak_incremental_bytes'],
                    owner='lattice-history-cli-destination:'+owner, reserve_bytes=plan['reserve_bytes']))
        yield resolve(backups, address, destination, reservation_fd=operation_fd,
                      destination_reservation_fd=destination_fd)


def _capacity(binding):
    spec = importlib.util.spec_from_file_location('_lattice_history_capacity', binding['ref'])
    capacity = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(capacity)
    return capacity
