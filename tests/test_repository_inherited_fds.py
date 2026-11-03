"""OS descriptor observations for constructor and subsequent native dispatch."""
import json
import os
from pathlib import Path
import sys

import pytest

from lattice.snapshot_repository import Repository, RepositoryLimits, atomic, identity


def test_native_commands_inherit_borrowed_resources_and_repository_lock(tmp_path):
    kit = tmp_path/'kit'
    kit.mkdir()
    trace = tmp_path/'observations.jsonl'
    with (tmp_path/'resource.lock').open('a+b') as resource:
        fd = resource.fileno()
        executable = kit/'restic'
        executable.write_text(f'''#!{sys.executable}
import json, os, sys
from pathlib import Path
expected = [{fd}] + ([int(sys.argv[-1])] if 'observe' in sys.argv else [])
observed = []
for fd in expected:
    try:
        info = os.fstat(fd)
        observed.append([fd, info.st_dev, info.st_ino])
    except OSError:
        observed.append([fd, None, None])
with Path({str(trace)!r}).open('a') as stream:
    stream.write(json.dumps(observed)+'\\n')
print(json.dumps({{'id':'a'*64}}))
''')
        executable.chmod(0o700)
        atomic(kit/'recovery.json', {'repository_id':'a'*64, 'binary_sha256':identity(executable)[0]})
        repo = Repository(tmp_path/'repo', kit, tmp_path/'control',
            limits=RepositoryLimits(min_free_bytes=1024), inherited_fds=(fd,fd))
        expected = [fd, os.fstat(fd).st_dev, os.fstat(fd).st_ino]
        assert json.loads(trace.read_text().splitlines()[0]) == [expected]
        with repo.locked():
            lock = repo._lock
            lock_expected = [lock, os.fstat(lock).st_dev, os.fstat(lock).st_ino]
            repo.run(['observe', str(lock)])
        assert json.loads(trace.read_text().splitlines()[1]) == [expected, lock_expected]
        assert os.fstat(fd)  # Borrowing never closes the caller's description.
    with pytest.raises(OSError):
        repo.run(['cat', 'config'])
    assert len(trace.read_text().splitlines()) == 2


def test_closed_descriptor_refuses_before_constructor_dispatch(tmp_path, monkeypatch):
    with (tmp_path/'resource').open('wb') as resource:
        fd = resource.fileno()
    import lattice.snapshot_repository as native
    monkeypatch.setattr(native.subprocess, 'Popen', lambda *args, **kwargs: pytest.fail('native launch'))
    with pytest.raises(OSError):
        Repository(tmp_path/'repo', tmp_path/'kit', tmp_path/'control', inherited_fds=(fd,))
    assert not (tmp_path/'control').exists()
