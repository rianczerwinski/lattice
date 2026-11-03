"""Owner-only lease inheritance through abrupt process loss (synthetic native)."""
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from lattice.repository_operation import operation
from lattice.snapshot_repository import atomic, identity


def test_direct_owner_native_child_retains_operation_after_owner_exit(tmp_path):
    repo, kit = tmp_path/'repo', tmp_path/'kit'
    repo.mkdir()
    kit.mkdir()
    native = kit/'restic'
    native.write_text(f'''#!{sys.executable}
import json, os, sys, time
from pathlib import Path
home = Path({str(tmp_path)!r})
if 'delay' in sys.argv:
    fd = int(sys.argv[-1])
    try:
        info = os.fstat(fd)
        observed = [info.st_dev, info.st_ino]
    except OSError:
        observed = None
    (home/'ready.json').write_text(json.dumps({{'fd_identity':observed}}))
    until = time.monotonic() + 20
    while not (home/'release').exists() and time.monotonic() < until:
        time.sleep(.02)
    (home/'exited').write_text('bounded synthetic native finished')
else:
    print(json.dumps({{'id':'a'*64}}))
''')
    native.chmod(0o700)
    atomic(kit/'recovery.json', {'repository_id':'a'*64, 'binary_sha256':identity(native)[0]})
    code = '''
from pathlib import Path
import sys
from lattice.snapshot_repository import Repository, RepositoryLimits
home = Path(sys.argv[1])
repo = Repository(home/'repo', home/'kit', home/'control', limits=RepositoryLimits(min_free_bytes=1024))
with repo.operation() as lease:
    repo.run(['delay', str(lease.fd)])
'''
    env = dict(os.environ, PYTHONPATH=str(Path(__file__).parents[1]), PYTHONDONTWRITEBYTECODE='1')
    with (tmp_path/'owner.log').open('wb') as log:
        child = subprocess.Popen([sys.executable, '-B', '-c', code, str(tmp_path)], env=env, stdout=log, stderr=log)
        try:
            deadline = time.monotonic()+10
            while not (tmp_path/'ready.json').exists():
                assert child.poll() is None, (tmp_path/'owner.log').read_text()
                assert time.monotonic() < deadline
                time.sleep(.02)
            assert json.loads((tmp_path/'ready.json').read_text())['fd_identity'] == [repo.stat().st_dev, repo.stat().st_ino]
            child.kill()  # Only the unreaped synthetic owner created above.
            child.wait(timeout=5)
            with pytest.raises(BlockingIOError):
                with operation(repo):
                    pytest.fail('orphan native lost operation exclusion')
            (tmp_path/'release').write_text('release synthetic native')
            deadline = time.monotonic()+5
            while True:
                try:
                    with operation(repo):
                        break
                except BlockingIOError:
                    assert time.monotonic() < deadline
                    time.sleep(.02)
            assert (tmp_path/'exited').exists()
        finally:
            (tmp_path/'release').write_text('ensure bounded synthetic native exits')
            if child.poll() is None:
                child.kill()
            child.wait(timeout=5)
