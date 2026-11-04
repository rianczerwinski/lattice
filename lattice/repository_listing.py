"""Bounded read-side enumeration of retained native snapshot metadata.

The JSON array may span the catalog disk budget. Each element still obeys the
ordinary command byte and strict-parser limits; paths are never accumulated.
Native output remains the independent existence authority, not catalog rows.
"""
from __future__ import annotations

import json

from .canonical import strict_json_loads
from .snapshot_index import SnapshotResourceRefusal
from .snapshot_repository import exact_id


def snapshot_rows(repo, tag, *, max_bytes):
    """Read one fresh, complete native command with bounded element memory.

    The caller must exhaust this iterator before claiming a complete census.
    Partial output, trailing data and missing array closure refuse. Retained
    stdout is diagnostic evidence only: retries always take a fresh census.
    """
    if type(max_bytes) is not int or max_bytes <= 0:
        raise ValueError('positive native listing byte bound required')
    path = repo.run(['snapshots', '--json', '--tag', tag], output_limit=max_bytes)
    if path.stat().st_size > max_bytes:
        raise SnapshotResourceRefusal('native listing byte budget')
    record_limit = repo.limits.command_output_bytes
    decoder = json.JSONDecoder()
    with path.open('r', encoding='utf-8', errors='strict', newline='') as source:
        buffer, ended = '', False

        def fill(size=65536):
            nonlocal buffer, ended
            repo.check()
            raw = source.read(min(size, record_limit + 1))
            ended = not raw
            buffer += raw

        def whitespace():
            nonlocal buffer
            buffer = buffer.lstrip(' \t\r\n')
            while not buffer and not ended:
                fill()
                buffer = buffer.lstrip(' \t\r\n')

        whitespace()
        # Restic versions may encode an empty nil slice as null.
        if buffer.startswith('null'):
            buffer = buffer[4:]
            whitespace()
            if buffer:
                raise OSError('native listing trailing data')
            return
        if not buffer.startswith('['):
            raise OSError('native listing must be an array')
        buffer = buffer[1:]
        first = True
        while True:
            whitespace()
            if buffer.startswith(']'):
                buffer = buffer[1:]
                whitespace()
                if buffer:
                    raise OSError('native listing trailing data')
                return
            if not first:
                if not buffer.startswith(','):
                    raise OSError('native listing missing separator/closure')
                buffer = buffer[1:]
                whitespace()
            if not buffer.startswith('{'):
                raise OSError('native listing snapshot object missing')
            while True:
                try:
                    stop = decoder.raw_decode(buffer)[1]
                    break
                except RecursionError as error:
                    raise ValueError('native listing snapshot nesting exceeded') from error
                except json.JSONDecodeError as error:
                    if ended:
                        raise OSError('native listing truncated/invalid snapshot') from error
                    if len(buffer.encode('utf-8')) > record_limit:
                        raise SnapshotResourceRefusal('native listing snapshot byte budget') from error
                    # Geometric growth bounds repeated prefix parsing work.
                    fill(max(65536, len(buffer)))
            raw = buffer[:stop].encode('utf-8')
            if len(raw) > record_limit:
                raise SnapshotResourceRefusal('native listing snapshot byte budget')
            value = strict_json_loads(raw)
            exact_id(value.get('id'))
            if not isinstance(value.get('tags'), list) or tag not in value['tags']:
                raise OSError('native listing snapshot tag differs')
            buffer = buffer[stop:]
            first = False
            repo.check()
            yield value
