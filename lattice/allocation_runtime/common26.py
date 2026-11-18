"""Exact packet binding and phase receipts for the sealed-image cost probe."""
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import stat
import sys
import time

ROOT = Path(__file__).resolve().parent


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    result = importlib.util.module_from_spec(spec)
    sys.modules[name] = result
    spec.loader.exec_module(result)
    return result


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def read(path):
    return json.loads(Path(path).read_bytes())


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def file_identity(path):
    path = Path(path)
    require(not any(p.is_symlink() for p in (path, *path.parents)), 'redirected image path')
    info = path.stat()
    require(stat.S_ISREG(info.st_mode), 'image is not a regular file')
    return dict(device=info.st_dev, inode=info.st_ino, size=info.st_size,
                mtime_ns=info.st_mtime_ns, ctime_ns=info.st_ctime_ns)


def image_unchanged(plan):
    image = Path(plan['image'])
    require(file_identity(image) == plan['image_identity'], 'historical image identity drift')
    require(not any(Path(str(image)+suffix).exists() or Path(str(image)+suffix).is_symlink()
                    for suffix in ('-wal', '-shm', '-journal')), 'historical image has a sidecar')
    require(digest(plan['snapshot']) == plan['snapshot_sha256'], 'snapshot receipt drift')
    snapshot = read(plan['snapshot'])
    require(snapshot['image_sha256'] == plan['image_sha256'] and snapshot['schema_version'] in (16, 17),
            'snapshot image binding differs')


def validate(binding_sha256):
    require(digest(ROOT/'binding.json') == binding_sha256, 'packet binding digest differs')
    binding = read(ROOT/'binding.json')
    for path, expected in binding['files'].items():
        require(digest(path) == expected, 'bound file drift: '+path)
    plan = read(ROOT/'plan.json')
    require(Path(sys.executable).resolve() == Path(plan['python']).resolve(), 'interpreter route differs')
    require(Path(sys.prefix).resolve() == Path(plan['python']).parent.parent.resolve(), 'runtime environment differs')
    require(plan['limits'] == dict(seconds=600, growth_bytes=1073741824, rss_bytes=536870912,
                                 free_floor_bytes=10737418240, admission_free_bytes=11811160064,
                                 sample_seconds=1), 'attribution limits differ')
    image_unchanged(plan)
    qualification = read(plan['supervisor_qualification'])
    require(qualification.get('complete') is True, 'native supervisor qualification missing')
    validate_adoption(plan)
    return plan


class Journal:
    """One atomic receipt per completed phase; no overall success manufactures one.

    atomic_json is the existing storage helper's file+directory-fsync publisher.
    The caller holds the private run lock through actual supervised teardown.
    """
    def __init__(self, home, context, save, adoption=None):
        self.home, self.context, self.save = Path(home), context, save
        self.home.mkdir(parents=True, exist_ok=True)
        self.done = []
        self.adoption = adoption

    def path(self, index):
        if self.adoption and index < len(self.adoption['receipts']):
            return Path(self.adoption['receipts'][index]['path'])
        return self.home / ('%03d.json' % index)

    def existing(self, index, phase):
        path = self.path(index)
        if not path.exists():
            require(not any(self.home.glob('[0-9][0-9][0-9].json')), 'phase receipts have a gap') if index == 0 else None
            return None
        item = read(path)
        expected_context = self.context
        if self.adoption and index < len(self.adoption['receipts']):
            require(digest(path) == self.adoption['receipts'][index]['sha256'], 'adopted receipt drift')
            expected_context = self.adoption['context']
        require(item.get('context') == expected_context and item.get('index') == index
                and item.get('phase') == phase and item.get('complete') is True,
                'phase receipt binding differs')
        require(item.get('previous_sha256') == (digest(self.path(index-1)) if index else None),
                'phase receipt predecessor differs')
        require(isinstance(item.get('seconds'), (int, float)) and math.isfinite(item['seconds'])
                and item['seconds'] >= 0, 'phase timing invalid')
        if phase == 'binding-image':
            require(item.get('result', {}).get('sha256') == self.context['image_sha256'],
                    'completed image hash differs')
        else:
            require(item.get('result', {}).get('check_returned') is True, 'phase check did not complete')
        return item

    def phase(self, index, phase, action):
        item = self.existing(index, phase)
        if item is None:
            # A later receipt must never bridge an absent predecessor.
            require(not any(int(p.stem) > index for p in self.home.glob('[0-9][0-9][0-9].json')),
                    'phase receipts have a gap')
            start = time.monotonic()
            result = action()
            item = dict(context=self.context, index=index, phase=phase, complete=True,
                        previous_sha256=digest(self.path(index-1)) if index else None,
                        seconds=time.monotonic()-start, result=result)
            self.save(self.path(index), item)
        self.done.append(dict(phase=phase, seconds=item['seconds'], receipt=str(self.path(index)),
                              sha256=digest(self.path(index))))
        return item


def validate_adoption(plan):
    adoption = read(plan['adoption'])
    for field in ('packet', 'plan', 'inventory'):
        require(digest(adoption[field]) == adoption[field+'_sha256'], 'predecessor '+field+' drift')
    predecessor = read(adoption['plan'])
    for key in ('image', 'image_identity', 'image_sha256', 'snapshot', 'snapshot_sha256',
                'candidate', 'candidate_binding_sha256', 'profile', 'python', 'limits'):
        require(plan[key] == predecessor[key], 'adopted computation/input differs: '+key)
    for path, expected in read(adoption['packet'])['files'].items():
        require(digest(path) == expected, 'predecessor computation/packet drift: '+path)
    image_unchanged(plan)
    inventory = read(adoption['inventory'])
    require(inventory['context'] == adoption['context'], 'predecessor context drift')
    require(adoption['context']['binding_sha256'] == adoption['packet_sha256'] and
            adoption['context']['plan_sha256'] == adoption['plan_sha256'], 'predecessor authority differs')
    receipts = adoption['receipts']
    require(len(receipts) == 13, 'requires exact 13-phase prefix')
    home = Path(adoption['home'])
    require(sorted(str(p) for p in (home/'phases').glob('*.json')) == [r['path'] for r in receipts],
            'predecessor phase set changed')
    require(sorted(str(p) for p in (home/'attempts').glob('*/supervision/result.json')) ==
            [r['path'] for r in adoption['teardowns']], 'predecessor attempt set changed')
    require(sorted(str(p) for p in (home/'attempts').glob('*')) ==
            [str(Path(r['path']).parent.parent) for r in adoption['teardowns']], 'unresolved predecessor attempt')
    for index, record in enumerate(receipts):
        path = Path(record['path'])
        require(path == home/'phases'/('%03d.json'%index) and digest(path) == record['sha256'], 'adopted receipt drift')
        item = read(path)
        require(item['index'] == index and item['phase'] == inventory['phases'][index] and
                item['context'] == adoption['context'] and item['complete'] is True, 'adopted prefix differs')
        require(item['previous_sha256'] == (receipts[index-1]['sha256'] if index else None), 'adopted chain differs')
        if index == 0:
            require(item['result']['sha256'] == plan['image_sha256'], 'adopted image hash differs')
        else:
            require(item['result']['check_returned'] is True, 'adopted phase incomplete')
    for record in adoption['teardowns']:
        require(digest(record['path']) == record['sha256'], 'predecessor teardown drift')
        result = read(record['path']); cleanup = result['teardown']
        require(result['complete'] is False and result['termination_uncertain'] is False and
                cleanup['remaining'] == [] and cleanup['lease_free'] is True and
                cleanup['termination_uncertain'] is False, 'predecessor teardown uncertain')
    return adoption
