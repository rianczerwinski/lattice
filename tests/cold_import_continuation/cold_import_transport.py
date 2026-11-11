"""Offline boundary checks: real admission/checkpoint logic, planted native bytes."""
from contextlib import nullcontext
from pathlib import Path
import json
import os

import pytest
from lattice.canonical import canonical_bytes
from lattice import snapshot_repository as sr
from lattice.repository_checkpoint import Checkpoints
from lattice import durability


class Transport:
    """Only native transport is substituted; no durability/integrity oracle."""
    def __init__(self, root):
        self.root = root
        self.snapshots = {}
        self.calls = []
        self.defect = None

    def run(self, args, *, cwd=None, **kwargs):
        self.calls.append(tuple(args))
        output = self.root / ('output-' + str(len(self.calls)))
        if args[0] == 'backup':
            raw = Path(args[args.index('--files-from-raw') + 1]).read_bytes()
            assert raw.endswith(b'\0')
            names = raw[:-1].decode('ascii').split('\0')
            payload = {name: (cwd / name).read_bytes() for name in names}
            snapshot = sr.sha(canonical_bytes([len(self.snapshots), sorted(payload)]))
            tags = [args[i+1] for i, v in enumerate(args) if v == '--tag']
            self.snapshots[snapshot] = {'payload': payload, 'tags': tags}
            output.write_bytes(canonical_bytes({'message_type': 'summary', 'snapshot_id': snapshot}))
        elif args[0] == 'dump':
            raw = self.snapshots[args[1]]['payload'][args[2].lstrip('/')]
            if self.defect == 'dump':
                value = json.loads(raw); value['unit'] = 'wrong'; raw = canonical_bytes(value)
            output.write_bytes(raw)
        elif args[0] == 'restore':
            target = Path(args[args.index('--target')+1])
            for name, raw in self.snapshots[args[1]]['payload'].items():
                if self.defect == 'missing' and name != 'batch.json':
                    continue
                if self.defect == 'payload' and name != 'batch.json':
                    raw = b'wrong'
                if self.defect == 'manifest' and name == 'batch.json':
                    value = json.loads(raw); value['unit'] = 'wrong'; raw = canonical_bytes(value)
                (target / name).write_bytes(raw)
            output.write_bytes(b'')
        elif args[0] == 'snapshots':
            tag = args[args.index('--tag')+1]
            output.write_bytes(canonical_bytes([{'id': key, 'tags': value['tags']}
                for key, value in self.snapshots.items() if tag in value['tags']]))
        else:
            raise AssertionError(args)
        return output
