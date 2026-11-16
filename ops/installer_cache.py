"""Source-derived CPython caches are disposable qualified-input metadata.

PEP 3147/488 names map each cache to a source already in the qualified baseline.
Decoded code is compared to a fresh compilation without executing it, rather
than treating every byte below __pycache__ as inert.
"""
import hashlib
import importlib.util
import io
import marshal
import os
from pathlib import Path
import stat
import sys


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def read_fd(inputs, descriptor):
    from lattice.migration_permit import PreparationDeferred
    before = os.fstat(descriptor)
    require(stat.S_ISREG(before.st_mode), 'unsupported cache/source object')
    if before.st_size > inputs.limits.row_bytes:
        raise PreparationDeferred('cache/source exceeds qualification row-byte budget')
    raw = bytearray()
    while True:
        inputs.tick()
        chunk = os.read(descriptor, min(1024*1024, inputs.limits.row_bytes-len(raw)+1))
        if not chunk:
            break
        raw.extend(chunk)
        if len(raw) > inputs.limits.row_bytes:
            raise PreparationDeferred('cache/source exceeds qualification row-byte budget')
    after = os.fstat(descriptor)
    require((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns)
            == (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns)
            and len(raw) == before.st_size, 'cache/source changed while reading')
    return bytes(raw)


def validate_payload(path, source, raw, source_bytes):
    # cache_from_source's directory follows the validator's pycache_prefix.
    # Qualification concerns the candidate's local cache, so retain only the
    # interpreter-derived filename and bind it to that candidate directory.
    options = {source.parent / '__pycache__' / Path(importlib.util.cache_from_source(str(source), optimization=level)).name: optimize
               for level, optimize in (('', 0), ('1', 1), ('2', 2))}
    require(path in options, 'unexpected interpreter cache tag/optimization: '+str(path))
    require(len(raw) >= 16 and raw[:4] == importlib.util.MAGIC_NUMBER
            and int.from_bytes(raw[4:8], 'little') in (0, 1, 3), 'invalid interpreter cache header')
    try:
        payload = io.BytesIO(raw[16:])
        cached = marshal.load(payload)
        expected = compile(source_bytes, str(source), 'exec', dont_inherit=True, optimize=options[path])
    except (ValueError, EOFError, TypeError, SyntaxError) as error:
        raise RuntimeError('invalid interpreter cache payload: '+str(path)) from error
    require(payload.tell() == len(raw)-16 and cached == expected,
            'interpreter cache code differs from bound source: '+str(path))


def validate_directory(inputs, identifier, root, relative, *, recording):
    """Use the existing disk-backed baseline, deadlines and no-follow descriptors."""
    from lattice.migration_permit import PreparationDeferred
    prefix = '' if relative.parent == Path('.') else str(relative.parent)+'/'
    found = inputs.db.execute("""SELECT 1 FROM baseline WHERE root=? AND kind='file'
        AND substr(path,1,?)=? AND instr(substr(path,?),'/')=0 AND substr(path,-3)='.py' LIMIT 1""",
        (identifier, len(prefix), prefix, len(prefix)+1)).fetchone()
    require(found is not None, 'cache directory has no bound source: '+str(root/relative))
    descriptor = inputs._open(root/relative, directory=True, recording=recording)
    count = 0
    try:
        with os.scandir(descriptor) as entries:
            for child in entries:
                inputs.tick()
                count += 1
                if count > inputs.limits.qualified_entries:
                    raise PreparationDeferred('cache qualification input-count budget exhausted')
                path = root/relative/child.name
                require(stat.S_ISREG(child.stat(follow_symlinks=False).st_mode), 'redirected/unsupported cache: '+str(path))
                # Match the PEP 3147/488 suffix at this known local cache
                # boundary. source_from_cache also consults pycache_prefix;
                # that unrelated process setting must not relocate the source.
                suffixes = [f'.{sys.implementation.cache_tag}{optimization}.pyc'
                            for optimization in ('', '.opt-1', '.opt-2')]
                suffix = next((value for value in suffixes if child.name.endswith(value)), None)
                require(suffix is not None and len(child.name) > len(suffix), 'invalid interpreter cache name: '+str(path))
                source = path.parent.parent / (child.name[:-len(suffix)] + '.py')
                source_relative = str(source.relative_to(root))
                expected = inputs.db.execute('SELECT kind,dev,ino,size,sha,mode FROM baseline WHERE root=? AND path=?',
                                             (identifier, source_relative)).fetchone()
                require(expected is not None and source.suffix == '.py', 'cache has no bound source: '+str(path))
                require(inputs._entry(root, source_relative, recording=recording) == expected,
                        'cache source differs from qualified baseline: '+str(source))
                source_fd = inputs._open(source, recording=recording)
                try:
                    source_bytes = read_fd(inputs, source_fd)
                finally:
                    os.close(source_fd)
                require(hashlib.sha256(source_bytes).hexdigest() == expected[4], 'cache source changed')
                cache_fd = os.open(child.name, os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK, dir_fd=descriptor)
                try:
                    raw = read_fd(inputs, cache_fd)
                finally:
                    os.close(cache_fd)
                validate_payload(path, source, raw, source_bytes)
                inputs.tick()
    finally:
        os.close(descriptor)
