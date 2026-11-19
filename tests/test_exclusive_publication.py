"""Exclusive publication preserves a foreign winner and keeps unsupported refusal."""
import errno
import os
from types import SimpleNamespace

import pytest

from lattice import repository_checkpoint as checkpoint


@pytest.mark.parametrize('kind', ['file', 'directory', 'symlink'])
def test_native_exclusive_publication_preserves_existing_destination(tmp_path, kind):
    stage, target = tmp_path/'stage', tmp_path/'target'
    if kind == 'directory':
        stage.mkdir(); target.mkdir()
    else:
        stage.write_bytes(b'new bytes')
        if kind == 'symlink':
            target.symlink_to('absent-synthetic-target')
        else:
            target.write_bytes(b'foreign bytes')
    before = target.lstat()
    with pytest.raises(FileExistsError):
        checkpoint.publish_materialization(stage, target)
    assert target.lstat().st_ino == before.st_ino
    assert stage.exists()
    if kind == 'file':
        assert target.read_bytes() == b'foreign bytes'


@pytest.mark.parametrize('kind', ['file', 'directory'])
def test_native_exclusive_publication_reaches_new_name(tmp_path, kind):
    stage, target = tmp_path/'stage', tmp_path/'target'
    if kind == 'directory':
        stage.mkdir()
        (stage/'payload').write_bytes(b'exact bytes')
    else:
        stage.write_bytes(b'exact bytes')
    inode = stage.stat().st_ino
    checkpoint.publish_materialization(stage, target)
    assert not stage.exists() and target.stat().st_ino == inode
    assert (target/'payload' if kind == 'directory' else target).read_bytes() == b'exact bytes'


@pytest.mark.parametrize('fault', ['missing-symbol', 'kernel-unsupported', 'cross-volume', 'io'])
def test_linux_publication_never_falls_back_to_replacing_rename(tmp_path, monkeypatch, fault):
    monkeypatch.setattr(checkpoint, 'sys', SimpleNamespace(platform='linux'))
    calls = []
    class Native:
        def __call__(self, *args):
            calls.append(args)
            assert args[-1] == 1
            return -1
    library = SimpleNamespace() if fault == 'missing-symbol' else SimpleNamespace(renameat2=Native())
    monkeypatch.setattr(checkpoint.ctypes, 'CDLL', lambda *args, **kwargs: library)
    code = {'missing-symbol': errno.ENOTSUP, 'kernel-unsupported': errno.ENOSYS,
            'cross-volume': errno.EXDEV, 'io': errno.EIO}[fault]
    monkeypatch.setattr(checkpoint.ctypes, 'get_errno', lambda: code)
    def forbidden(*args, **kwargs):
        pytest.fail('exclusive publication fell back to replacing rename')
    monkeypatch.setattr(os, 'rename', forbidden)
    monkeypatch.setattr(os, 'replace', forbidden)
    with pytest.raises(OSError) as observed:
        checkpoint.publish_materialization(tmp_path/'stage', tmp_path/'target')
    assert observed.value.errno == code
    assert bool(calls) == (fault != 'missing-symbol')
