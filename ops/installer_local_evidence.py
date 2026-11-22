"""Lossless local encoding of failed, unsealed installer copy candidates.

These are diagnostic bytes, never completed rollback images. The native
maintenance lock excludes capture/recovery, and published/ready images refuse.
Gzip follows snapshot.py; independent decoding precedes raw retirement.
"""
from pathlib import Path
import argparse
import gzip
import hashlib
import importlib.util
import json
import os
import re
import resource
import stat
import subprocess
import time

BLOCK = 256 * 1024
UNIT = 64 * 1024 * 1024


def sha(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def identity(path):
    s = path.lstat()
    if not stat.S_ISREG(s.st_mode) or s.st_nlink != 1 or s.st_uid != os.getuid():
        raise ValueError('evidence must be an owned regular single-link candidate')
    return [s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns, s.st_mode, s.st_uid, s.st_gid]


def attributes(path):
    if hasattr(os, 'listxattr'):
        return {name:os.getxattr(path, name).hex() for name in os.listxattr(path)}
    listing = subprocess.run(['/usr/bin/xattr', str(path)], capture_output=True, check=True, timeout=5)
    names = listing.stdout.decode('utf-8').splitlines()
    if len(names) > 32 or any(not re.fullmatch('[A-Za-z0-9_.-]{1,128}', name) for name in names):
        raise ValueError('candidate attribute names exceed the qualified metadata envelope')
    result = {}
    for name in names:
        raw = subprocess.run(['/usr/bin/xattr', '-px', name, str(path)], capture_output=True,
                             check=True, timeout=5).stdout
        if len(raw) > 256*1024:
            raise ValueError('candidate attribute exceeds the qualified metadata envelope')
        result[name] = bytes.fromhex(raw.decode('ascii')).hex()
    return result


def restore_metadata(path, record):
    for name, value in record['source_attributes'].items():
        if hasattr(os, 'setxattr'):
            os.setxattr(path, name, bytes.fromhex(value))
        else:
            subprocess.run(['/usr/bin/xattr', '-wx', name, value, str(path)],
                           capture_output=True, check=True, timeout=5)
    os.chown(path, record['source_identity'][6], record['source_identity'][7])
    os.chmod(path, stat.S_IMODE(record['source_identity'][5]))
    os.utime(path, ns=(record['source_identity'][3], record['source_identity'][3]))


def save(i, path, value):
    if value.get('contract_version') == 'LatticeUnsealedInstallerEvidence/1.0':
        elapsed = max(0, time.time()-value['started_seconds'])
        usage = resource.getrusage(resource.RUSAGE_SELF)
        value.update(elapsed_seconds=elapsed, cpu_seconds=usage.ru_utime+usage.ru_stime,
                     peak_rss_native_units=usage.ru_maxrss, free_bytes=os.statvfs(path.parent).f_bavail*os.statvfs(path.parent).f_frsize,
                     eta_seconds=None, eta_qualification='unmeasured')
    i.write_atomic(path, (json.dumps(value, indent=2)+'\n').encode(), mode=0o600)


def decode(home, record, output=None):
    total = 0
    digest = hashlib.sha256()
    for unit in record['units']:
        if not re.fullmatch('[0-9]{6}\\.gz', unit['path']) or not 0 < unit['bytes'] <= record['unit_bytes']:
            raise ValueError('invalid retained evidence unit')
        path = home/unit['path']
        if path.resolve() != path or sha(path) != unit['encoded_sha256']:
            raise ValueError('encoded diagnostic evidence differs')
        count = 0
        part = hashlib.sha256()
        with gzip.open(path, 'rb') as stream:
            while block := stream.read(BLOCK):
                count += len(block)
                if count > unit['bytes']:
                    raise ValueError('decoded evidence exceeds its declared unit')
                part.update(block)
                digest.update(block)
                if output is not None:
                    output.write(block)
        if count != unit['bytes'] or part.hexdigest() != unit['sha256']:
            raise ValueError('decoded evidence unit differs')
        total += count
    if total != record['source_identity'][2] or digest.hexdigest() != record['source_sha256']:
        raise ValueError('decoded evidence differs from original bytes')


def compact(i, home, source, *, maximum_encoded_bytes, unit_bytes=UNIT):
    """Caller supplies a native shared-volume reservation for encoded bytes."""
    with i.maintenance_lock():
        root = i.DEFAULT_DATA_ROOT/'backups/local-upgrades'
        if (home.parent != root or not re.fullmatch('[a-f0-9]{32}', home.name)
                or home.resolve() != home or source.resolve() != source
                or source.parent.parent != home/'capture-candidates'
                or not re.fullmatch('[a-f0-9]{32}', source.parent.name)
                or source.name != 'lattice.sqlite3'):
            raise ValueError('select one exact native local-upgrade capture candidate')
        if (i.read_maintenance_record() is not None or
                any((home/name).exists() for name in ('snapshot.json', 'capture-ready.json', 'restore-ready.json'))):
            raise ValueError('active or completed recovery evidence cannot be compacted')
        status_raw = (home/'status.json').read_bytes()
        if json.loads(status_raw).get('phase') != 'failed':
            raise ValueError('only failed unsealed diagnostic candidates can be encoded')
        archive = home/'retained-evidence'/source.parent.name
        record_path = archive/'record.json'
        if archive.resolve() != archive or record_path.is_symlink():
            raise ValueError('retained evidence path is redirected')
        if record_path.exists():
            record = json.loads(record_path.read_bytes())
            if (record['source'] != str(source) or record['code_sha256'] != sha(Path(__file__))
                    or record['maximum_encoded_bytes'] != maximum_encoded_bytes
                    or record['unit_bytes'] != unit_bytes):
                raise ValueError('retained evidence execution binding differs')
            if not source.exists():
                decode(archive, record)
                record['phase'] = 'raw-retired'
                save(i, record_path, record)
                return record
        else:
            if maximum_encoded_bytes <= 0 or unit_bytes <= 0:
                raise ValueError('positive explicit encoding limits required')
            original = identity(source)
            if any(Path(str(source)+suffix).exists() for suffix in ('-wal', '-shm', '-journal')):
                raise ValueError('candidate sidecars require owner reconciliation')
            source_attributes = attributes(source)
            # ACLs are not Unix mode bits; refuse rather than silently discard.
            acl = subprocess.run(['/bin/ls', '-lde', str(source)], capture_output=True, check=True, timeout=5)
            if len(acl.stdout.splitlines()) != 1:
                raise ValueError('candidate ACL requires a compatible encoding')
            archive.mkdir(parents=True, mode=0o700)
            i.write_atomic(archive/'original-status.json', status_raw, mode=0o600)
            record = {'contract_version':'LatticeUnsealedInstallerEvidence/1.0', 'phase':'encoding',
                'source':str(source), 'source_identity':original, 'source_sha256':None,
                'code_sha256':sha(Path(__file__)), 'maximum_encoded_bytes':maximum_encoded_bytes,
                'unit_bytes':unit_bytes, 'units':[], 'started_at':time.strftime('%Y%m%dT%H%M%S'),
                'started_seconds':time.time(),
                'purpose':'Exact failed-copy diagnostic bytes; not a completed recovery point',
                'original_status_sha256':hashlib.sha256(status_raw).hexdigest()}
            record['source_attributes'] = source_attributes
            save(i, record_path, record)
        if identity(source) != record['source_identity']:
            raise ValueError('diagnostic source changed; original retained')
        encoded = sum(u['encoded_bytes'] for u in record['units'])
        digest = hashlib.sha256()
        with source.open('rb') as input_stream:
            index = 0
            while input_stream.tell() < record['source_identity'][2]:
                count = min(unit_bytes, record['source_identity'][2]-input_stream.tell())
                part = hashlib.sha256()
                if index < len(record['units']):
                    unit = record['units'][index]
                    remaining = count
                    while remaining:
                        block = input_stream.read(min(BLOCK, remaining))
                        if not block:
                            raise ValueError('diagnostic source ended early')
                        part.update(block); digest.update(block); remaining -= len(block)
                    if part.hexdigest() != unit['sha256'] or sha(archive/unit['path']) != unit['encoded_sha256']:
                        raise ValueError('completed evidence unit differs')
                else:
                    path = archive/f'{index:06d}.gz'
                    # A killed active unit is uncommitted and safely replaced;
                    # every completed unit retains its independent byte binding.
                    if path.exists() or path.is_symlink():
                        identity(path)
                    with path.open('wb') as raw:
                        os.chmod(path, 0o600)
                        with gzip.GzipFile(filename='', mode='wb', compresslevel=1, fileobj=raw, mtime=0) as output:
                            remaining = count
                            while remaining:
                                block = input_stream.read(min(BLOCK, remaining))
                                if not block:
                                    raise ValueError('diagnostic source ended early')
                                output.write(block); part.update(block); digest.update(block); remaining -= len(block)
                                if encoded+raw.tell()+BLOCK > maximum_encoded_bytes:
                                    raise ValueError('encoded evidence allowance exhausted; original retained')
                        raw.flush(); os.fsync(raw.fileno())
                    encoded += path.stat().st_size
                    if encoded > maximum_encoded_bytes:
                        raise ValueError('encoded evidence allowance exhausted; original retained')
                    record['units'].append({'path':path.name, 'bytes':count, 'sha256':part.hexdigest(),
                        'encoded_bytes':path.stat().st_size, 'encoded_sha256':sha(path)})
                    record.update(completed_bytes=input_stream.tell(), encoded_bytes=encoded,
                                  checkpoint_at=time.strftime('%Y%m%dT%H%M%S'))
                    save(i, record_path, record)
                index += 1
        record['source_sha256'] = digest.hexdigest()
        record['phase'] = 'verifying'
        save(i, record_path, record)
        decode(archive, record)
        if identity(source) != record['source_identity']:
            raise ValueError('diagnostic source changed before retirement')
        opened = subprocess.run(['/usr/sbin/lsof', '-t', '--', str(source)], capture_output=True, timeout=5)
        if opened.returncode not in (0, 1) or opened.stdout or opened.stderr:
            raise ValueError('candidate has an active or unavailable reader census')
        record.update(phase='verified', verified_at=time.strftime('%Y%m%dT%H%M%S'),
                      reported_original_allocation=source.stat().st_blocks*512)
        save(i, record_path, record)
        if identity(source) != record['source_identity']:
            raise ValueError('diagnostic source changed at retirement')
        source.unlink()
        i.sync_directory(source.parent)
        record.update(phase='raw-retired', retired_at=time.strftime('%Y%m%dT%H%M%S'))
        save(i, record_path, record)
        return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--storage', type=Path, required=True)
    parser.add_argument('--storage-sha256', required=True)
    sub = parser.add_subparsers(dest='action', required=True)
    encode = sub.add_parser('compact')
    encode.add_argument('--home', type=Path, required=True)
    encode.add_argument('--source', type=Path, required=True)
    encode.add_argument('--maximum-encoded-bytes', type=int, required=True)
    restore = sub.add_parser('restore')
    restore.add_argument('--record', type=Path, required=True)
    restore.add_argument('--record-sha256', required=True)
    restore.add_argument('--to', type=Path, required=True)
    args = parser.parse_args()
    if args.storage.resolve() != args.storage or sha(args.storage) != args.storage_sha256:
        raise ValueError('exact native shared-volume admission helper required')
    spec = importlib.util.spec_from_file_location('installer_evidence_storage', args.storage)
    storage = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(storage)
    from ops import install as installer
    try:
        if args.action == 'compact':
            with storage.reservation(args.home, args.maximum_encoded_bytes+64*1024**2,
                                     owner='lattice-unsealed-installer-evidence'):
                result = compact(installer, args.home, args.source, maximum_encoded_bytes=args.maximum_encoded_bytes)
        else:
            if sha(args.record) != args.record_sha256:
                raise ValueError('exact evidence record required')
            record = json.loads(args.record.read_bytes())
            with storage.reservation(args.to.parent, record['source_identity'][2]+64*1024**2,
                                     owner='lattice-unsealed-installer-evidence-restore'):
                with args.to.open('xb') as output:
                    os.chmod(args.to, 0o600)
                    decode(args.record.parent, record, output)
                    output.flush(); os.fsync(output.fileno())
                restore_metadata(args.to, record)
            result = {'restored':str(args.to), 'sha256':sha(args.to), 'source':record['source']}
    except storage.InsufficientSpace as error:
        result = {'state':'deferred', 'reason':str(error)}
    print(json.dumps(result))


if __name__ == '__main__':
    main()
