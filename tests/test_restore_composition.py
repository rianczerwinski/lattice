"""Composition regressions using a synthetic executable; no backend is run."""
import fcntl
import json
import os
from pathlib import Path
import sys

import pytest

from lattice import snapshot_repository as repository
from lattice.allocation_retirement import _ACTIVE
from lattice.production_writer_boundary import MARKER


def test_initialization_forwards_description_at_every_native_launch(tmp_path, monkeypatch):
    # The child independently probes the parent's exclusive flock. Merely
    # reopening the same inode conflicts; a missing descriptor fails fstat.
    monkeypatch.delenv('LATTICE_RESTORE_FOREGROUND', raising=False)
    monkeypatch.delenv('LATTICE_FINAL21_VOLUME_LEASE', raising=False)
    monkeypatch.delenv('LATTICE_GUARDIAN_PID', raising=False)
    lock = tmp_path/'parent-lock'
    fd = os.open(lock, os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    original_popen = repository.subprocess.Popen
    def launch(command, **kwargs):
        assert fd in kwargs['pass_fds'], 'initialization launch lost inherited descriptor'
        return original_popen(command, **kwargs)
    monkeypatch.setattr(repository.subprocess, 'Popen', launch)
    events = tmp_path/'launches.jsonl'
    executable = tmp_path/'synthetic-native'
    executable.write_text('#!'+sys.executable+'\n'+f'''
import fcntl,json,os,sys
from pathlib import Path
fd={fd}
expected={list((os.fstat(fd).st_dev, os.fstat(fd).st_ino))!r}
actual=os.fstat(fd)
assert [actual.st_dev,actual.st_ino]==expected, 'initialization descriptor identity lost'
fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
args=sys.argv[6:]
with open({str(events)!r},'a') as stream:
    stream.write(json.dumps(dict(arguments=args,fd=fd,description_valid=True))+'\\n')
if args[0]=='init':Path(sys.argv[2]).mkdir()
print(json.dumps(dict(id='a'*64)) if args[0]=='cat' else 'synthetic-native-version')
''')
    executable.chmod(0o700)
    try:
        value = repository.Repository.initialize(tmp_path/'repo',tmp_path/'kit',tmp_path/'control',
            binary=executable,limits=repository.RepositoryLimits(min_free_bytes=1),inherited_fds=(fd,fd))
        rows = [json.loads(line) for line in events.read_text().splitlines()]
        assert [row['arguments'] for row in rows] == [
            ['init','--repository-version','2'], ['cat','config'], ['version'], ['cat','config']
        ], 'initialization did not preserve all four native launch boundaries'
        assert all(row['description_valid'] for row in rows)
        assert value.inherited_fds == (fd,), 'initialization constructor lost inherited description'
    finally:
        os.close(fd)


def test_marked_control_without_route_coverage_refuses_before_native_effects(tmp_path, monkeypatch):
    control = tmp_path/'control'
    control.mkdir()
    (control/MARKER).write_text(json.dumps({'qualification': {'ref': str(tmp_path/'not-read')}}))
    item = object.__new__(repository.Repository)
    item.path, item.kit, item.control = (tmp_path/name for name in ('repo','kit','control'))
    item.commands = 0
    item.limits = repository.RepositoryLimits(min_free_bytes=1)
    item.binary = Path(sys.executable)
    item.cancel = None
    item.inherited_fds = ()
    item.native_route_required = False
    item.restore_foreground = True
    token = _ACTIVE.set(None)
    monkeypatch.setattr(repository.subprocess,'Popen',lambda *a,**k: pytest.fail('protected native dispatch reached effects'))
    before = sorted(control.iterdir())
    try:
        with pytest.raises(OSError,match='unmediated supported writer refused before effect: repository.native-command'):
            item.run(['cat','config'])
        assert sorted(control.iterdir()) == before, 'protected native control allocated before refusal'
    finally:
        _ACTIVE.reset(token)
