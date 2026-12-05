"""Native Linux write-scope checks, isolated from the pytest process."""
import os
from pathlib import Path
import subprocess
import sys

import pytest


pytestmark = pytest.mark.skipif(
    sys.platform != "linux" or os.uname().machine != "x86_64",
    reason="Requires the native Linux x86-64 Landlock API",
)


_WORKER = """
import errno
import os
from pathlib import Path
import subprocess
import sys

root, outside = map(Path, sys.argv[1:3])
fd, private_fd = map(int, sys.argv[3:])
try:
    os.fstat(private_fd)
except OSError as error:
    assert error.errno == errno.EBADF
else:
    raise AssertionError("a close-on-exec outside handle reached the worker")
os.write(fd, b"approved handle")
subprocess.run(
    [sys.executable, "-B", "-c",
     "from pathlib import Path; import sys; Path(sys.argv[1]).write_bytes(b'child')",
     str(root / "child")],
    check=True, timeout=3,
)
assert (root / "child").read_bytes() == b"child"
for target in (outside / "not-created", outside / "sentinel"):
    try:
        target.write_bytes(b"outside effect")
    except OSError as error:
        assert error.errno == errno.EACCES, error
    else:
        raise AssertionError("outside mutation succeeded")
"""


_LAUNCH = """
import os
from pathlib import Path
import sys
from lattice.allocation_runtime.linux_write_fence import exec_backup_with_write_fence

root, outside, lease = map(Path, sys.argv[1:4])
fd, device, inode, authority = map(int, sys.argv[4:8])
private_fd = os.open(outside / "sentinel", os.O_WRONLY | os.O_CLOEXEC)
bindings = {fd: lease} if authority else {}
exec_backup_with_write_fence(
    [sys.executable, "-B", "-c", sys.argv[8], str(root), str(outside), str(fd), str(private_fd)],
    environment=os.environ, roots={root: (device, inode)}, inherited=bindings,
)
"""


@pytest.mark.parametrize("case", ["admitted", "unbound", "substituted", "moved-root"])
def test_linux_backup_write_fence(tmp_path, case):
    root, outside = tmp_path / "storage", tmp_path / "outside"
    root.mkdir()
    outside.mkdir()
    identity = root.stat()
    lease = root / "lease"
    lease.write_bytes(b"")
    sentinel = outside / "sentinel"
    sentinel.write_bytes(b"host marker")
    inherited = sentinel if case in {"unbound", "substituted"} else lease
    if case == "moved-root":
        root.rename(tmp_path / "old-storage")
        root.mkdir()
        lease.write_bytes(b"")

    fd = os.open(inherited, os.O_WRONLY)
    try:
        result = subprocess.run(
            [sys.executable, "-B", "-c", _LAUNCH, str(root), str(outside), str(lease),
             str(fd), str(identity.st_dev), str(identity.st_ino), str(int(case != "unbound")), _WORKER],
            pass_fds=(fd,), stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=10,
        )
    finally:
        os.close(fd)

    if case == "admitted":
        assert result.returncode == 0, result.stderr
        assert lease.read_bytes() == b"approved handle"
        assert (root / "child").read_bytes() == b"child"
    else:
        expected = {
            "unbound": f"unbound descriptor {fd}",
            "substituted": f"backup descriptor {fd} differs from its bound path",
            "moved-root": "backup write root identity changed",
        }
        assert result.returncode != 0 and expected[case] in result.stderr, result.stderr
        assert not (root / "child").exists()
        assert lease.read_bytes() == b""
    assert sentinel.read_bytes() == b"host marker"
    assert not (outside / "not-created").exists()
