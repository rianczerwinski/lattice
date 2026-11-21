"""Generation identity and queued allocation histories; synthetic owned files only."""
import ctypes
import errno
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from lattice import file_birth as metadata, backup_allocation as allocation
from test_backup_allocation import ledger_factory, seal


@pytest.fixture
def handle_backend(monkeypatch):
    """Use the native capture boundary with planted handle generations."""
    identities = {}
    def handle(fd):
        info = os.fstat(fd)
        key = (info.st_dev, info.st_ino)
        return identities.setdefault(key, 'generation:' + str(info.st_ino))
    monkeypatch.setattr(metadata, '_handle', handle)
    original_capture = metadata._capture
    # Exercise descriptor pinning on either host without replacing process sys
    # or os globals. Darwin has no O_PATH, so the controlled synthetic opener
    # uses read-only descriptors and never reads payload bytes.
    monkeypatch.setattr(metadata, 'sys', SimpleNamespace(platform='linux'))
    monkeypatch.setattr(metadata, 'os', SimpleNamespace(**{
        **{name: getattr(os, name) for name in ('open','close','dup','fstat','O_NOFOLLOW','O_CLOEXEC')},
        'O_PATH': getattr(os, 'O_PATH', os.O_RDONLY)}))
    return identities, original_capture


def test_generation_survives_growth_rename_and_hardlink(tmp_path, handle_backend):
    path = tmp_path / 'first'
    path.write_bytes(b'a' * 8192)
    original = metadata.lstat(path)
    path.write_bytes(b'b' * 16384)
    final = path.with_name('final')
    path.rename(final)
    alias = path.with_name('alias')
    os.link(final, alias)
    for name in (final, alias):
        info = metadata.lstat(name)
        assert metadata.birth(info) == metadata.birth(original)
        assert (info.st_dev, info.st_ino) == (original.st_dev, original.st_ino)
        assert info.st_size == 16384
    assert metadata.lstat(alias).st_nlink == 2


def test_open_unlinked_descriptor_keeps_generation(tmp_path, handle_backend):
    path = tmp_path / 'spill'
    path.write_bytes(b's' * 8192)
    original = metadata.lstat(path)
    with path.open('rb') as stream:
        path.unlink()
        info = metadata.fstat(stream.fileno())
        assert info.st_nlink == 0
        assert metadata.birth(info) == metadata.birth(original)
        assert (info.st_dev, info.st_ino, info.st_size) == (original.st_dev, original.st_ino, 8192)


@pytest.mark.parametrize('size', [0, 129])
def test_invalid_native_handle_size_refuses(monkeypatch, size):
    def invalid(fd, path, output, mount, flags):
        ctypes.cast(output, ctypes.POINTER(metadata._FileHandle)).contents.size = size
        return 0
    monkeypatch.setattr(metadata, '_query', lambda: invalid)
    with pytest.raises(OSError, match='handle size invalid'):
        metadata._handle(123)


@pytest.mark.parametrize('code', [errno.EOPNOTSUPP, errno.EACCES, errno.EOVERFLOW])
def test_native_error_is_not_unknown_identity(monkeypatch, code):
    def refused(*args):
        ctypes.set_errno(code)
        return -1
    monkeypatch.setattr(metadata, '_query', lambda: refused)
    with pytest.raises(OSError, match='allocation file-handle identity') as error:
        metadata._handle(123)
    assert error.value.errno == code


def test_plain_stat_without_birth_cannot_become_shared_unknown():
    with pytest.raises(OSError, match='birth identity unavailable'):
        metadata.birth(SimpleNamespace(st_dev=1, st_ino=7))


def test_recycled_identity_cannot_inherit_baseline_credit(ledger_factory, monkeypatch, handle_backend):
    f = ledger_factory
    path = f.repository / 'recycled'
    path.write_bytes(b'1' * 32768)
    old_info = metadata.lstat(path)
    ledger = f.open()
    seal(ledger)
    path.unlink()
    path.write_bytes(b'2' * 16384)
    target_ino = path.stat().st_ino
    _, native = handle_backend
    def recycled(fd):
        observed = native(fd)
        if observed.st_ino == target_ino:
            info = SimpleNamespace(**{name: getattr(observed, name) for name in dir(observed.info) if name.startswith('st_')})
            info.st_ino = old_info.st_ino
            # Creation timestamps can also collide; only the native generation
            # distinguishes these two planted histories at the same pathname.
            for name in ('st_birthtime_ns', 'st_birthtime'):
                if hasattr(old_info, name):
                    setattr(info, name, getattr(old_info, name))
            return metadata._Metadata(info, 'different-generation')
        return observed
    monkeypatch.setattr(metadata, '_capture', recycled)
    ledger.sample()
    row = ledger.db.execute('SELECT birth,base FROM files WHERE path=?', (str(path),)).fetchone()
    assert row[1] == 0  # Reused identity must never inherit the retired baseline.
    assert row[0] != metadata.birth(old_info)
    assert ledger.db.execute('SELECT amount FROM growth WHERE dev=? AND ino=? AND birth=?',
                            (old_info.st_dev, old_info.st_ino, row[0])).fetchone() == (16384,)


def test_queued_positive_measurement_survives_unlink(ledger_factory, handle_backend):
    f = ledger_factory
    ledger = f.open()
    seal(ledger)
    path = f.repository / 'transient'
    path.write_bytes(b't' * 32768)
    ledger.watch(path)
    captured = metadata.lstat(path)
    path.unlink()
    ledger._flush()
    assert ledger.db.execute('SELECT amount FROM growth WHERE dev=? AND ino=? AND birth=?',
        (captured.st_dev, captured.st_ino, metadata.birth(captured))).fetchone() == (32768,)


def test_distinct_postbaseline_generations_accumulate_after_reopen(ledger_factory, monkeypatch, handle_backend):
    f = ledger_factory
    ledger = f.open()
    seal(ledger)
    path = f.repository / 'reused-name'
    path.write_bytes(b'a' * 32768)
    ledger.sample()
    first = metadata.lstat(path)
    f.close(ledger)
    path.unlink()
    path.write_bytes(b'b' * 16384)
    target_ino = path.stat().st_ino
    _, native = handle_backend
    def successor(fd):
        observed = native(fd)
        if observed.st_ino == target_ino:
            info = SimpleNamespace(**{name: getattr(observed, name) for name in dir(observed.info) if name.startswith('st_')})
            info.st_ino = first.st_ino
            for name in ('st_birthtime_ns', 'st_birthtime'):
                if hasattr(first, name):
                    setattr(info, name, getattr(first, name))
            return metadata._Metadata(info, 'successor-generation')
        return observed
    monkeypatch.setattr(metadata, '_capture', successor)
    resumed = f.open()
    resumed.sample()
    rows = resumed.db.execute('SELECT amount FROM growth WHERE dev=? AND ino=? ORDER BY amount',
                              (first.st_dev, first.st_ino)).fetchall()
    assert rows == [(16384,), (32768,)]


def test_ambiguous_legacy_ledger_is_preserved_and_refused(ledger_factory):
    f = ledger_factory
    ledger = f.open()
    seal(ledger)
    ledger.db.execute("UPDATE files SET birth='unknown'")
    ledger.db.execute("DELETE FROM state WHERE k='allocation-birth-policy'")
    ledger.db.commit()
    original = ledger.db.execute('SELECT path,birth,base FROM files ORDER BY path').fetchall()
    f.close(ledger)
    with pytest.raises(OSError, match='legacy allocation birth identity is ambiguous'):
        f.open()
    import sqlite3
    with sqlite3.connect(f.home / 'ledger' / 'ledger.sqlite3') as db:
        assert db.execute('SELECT path,birth,base FROM files ORDER BY path').fetchall() == original


def test_descriptor_reuse_cannot_mix_metadata_generations(tmp_path, monkeypatch, handle_backend):
    original, replacement = tmp_path / 'original', tmp_path / 'replacement'
    original.write_bytes(b'a')
    replacement.write_bytes(b'b')
    fd = os.open(original, os.O_RDONLY)
    expected = metadata.lstat(original)
    native_handle = metadata._handle
    reopened = []
    def reuse_original(pinned):
        os.close(fd)
        reopened.append(os.open(replacement, os.O_RDONLY))
        assert reopened[0] == fd
        return native_handle(pinned)
    monkeypatch.setattr(metadata, '_handle', reuse_original)
    try:
        captured = metadata.fstat(fd)
        assert captured.st_ino == expected.st_ino
        assert metadata.birth(captured) == metadata.birth(expected)
        assert os.fstat(fd).st_ino == replacement.stat().st_ino != captured.st_ino
    finally:
        os.close(fd)


def test_opaque_handle_encoding_preserves_kind_and_exact_bytes(monkeypatch):
    def query(fd, path, output, mount, flags):
        assert (fd, path, flags) == (123, b'', 0x1000)
        result = ctypes.cast(output, ctypes.POINTER(metadata._FileHandle)).contents
        assert result.size == 128
        result.kind, result.size = 7, 4
        result.data[:4] = b'\x00\x01\x00\xff'
        return 0
    monkeypatch.setattr(metadata, '_query', lambda: query)
    assert metadata._handle(123) == 'linux-handle:7:000100ff'


def test_policy_change_cannot_reinterpret_an_existing_ledger(ledger_factory):
    f = ledger_factory
    ledger = f.open()
    seal(ledger)
    ledger.put('allocation-birth-policy', 'different-generation-policy')
    f.close(ledger)
    with pytest.raises(OSError, match='birth identity policy changed'):
        f.open()


def test_failed_path_observation_closes_its_descriptor(tmp_path, monkeypatch, handle_backend):
    path = tmp_path / 'unsupported'
    path.write_bytes(b'x')
    seen = []
    def refused(fd):
        seen.append(fd)
        raise OSError(errno.EOPNOTSUPP, 'unsupported synthetic handle')
    monkeypatch.setattr(metadata, '_handle', refused)
    with pytest.raises(OSError, match='unsupported synthetic handle'):
        metadata.lstat(path)
    assert len(seen) == 1
    with pytest.raises(OSError) as error:
        os.fstat(seen[0])
    assert error.value.errno == errno.EBADF


@pytest.mark.skipif(__import__('sys').platform != 'linux', reason='requires the actual Linux file-handle interface')
def test_native_linux_generation_lifecycle(tmp_path):
    """Real kernel/FS handles; no stub, provider, service or existing payload."""
    path, alias = tmp_path / 'native', tmp_path / 'alias'
    path.write_bytes(b'a' * 8192)
    first = metadata.lstat(path)
    original_key = (first.st_dev, first.st_ino, metadata.birth(first))
    assert original_key[2].startswith('linux-handle:')
    os.link(path, alias)
    assert metadata.birth(metadata.lstat(alias)) == original_key[2]
    with path.open('rb') as stream:
        path.unlink()
        alias.unlink()
        unlinked = metadata.fstat(stream.fileno())
        assert unlinked.st_nlink == 0
        assert (unlinked.st_dev, unlinked.st_ino, metadata.birth(unlinked)) == original_key
    path.write_bytes(b'b' * 4096)
    second = metadata.lstat(path)
    assert (second.st_dev, second.st_ino, metadata.birth(second)) != original_key
    renamed = tmp_path / 'renamed'
    path.rename(renamed)
    assert metadata.birth(metadata.lstat(renamed)) == metadata.birth(second)
