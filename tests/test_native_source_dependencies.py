"""Native test selection and cache identity bind real executable bytes."""
import hashlib
import subprocess

import pytest

from ops.source_verification import native_dependency_binding, native_restic, verification_binding


@pytest.fixture(autouse=True)
def unpinned(monkeypatch):
    monkeypatch.delenv('LATTICE_QUALIFICATION_RESTIC', raising=False)
    monkeypatch.delenv('LATTICE_QUALIFICATION_RESTIC_SHA256', raising=False)


def executable(path, raw=b'#!/bin/sh\nexit 0\n'):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    path.chmod(0o700)
    return path


def test_path_selected_native_executable_has_no_homebrew_assumption(tmp_path, monkeypatch):
    binary = executable(tmp_path/'linux-bin/restic')
    monkeypatch.setenv('PATH', str(binary.parent))
    assert native_restic() == binary.resolve()
    assert native_dependency_binding() == {'restic': {
        'path': str(binary.resolve()), 'sha256': hashlib.sha256(binary.read_bytes()).hexdigest()}}


def test_explicit_executable_and_optional_hash_take_precedence(tmp_path, monkeypatch):
    binary = executable(tmp_path/'qualified/restic')
    fallback = executable(tmp_path/'path/restic', b'other executable bytes')
    monkeypatch.setenv('PATH', str(fallback.parent))
    monkeypatch.setenv('LATTICE_QUALIFICATION_RESTIC', str(binary))
    monkeypatch.setenv('LATTICE_QUALIFICATION_RESTIC_SHA256', hashlib.sha256(binary.read_bytes()).hexdigest())
    assert native_restic() == binary.resolve()
    binary.write_bytes(b'changed at same path')
    with pytest.raises(ValueError, match='differs'):
        native_restic()


def test_absence_is_an_observed_cache_input_and_a_native_test_refusal(monkeypatch):
    monkeypatch.setenv('PATH', '')
    assert native_dependency_binding() == {'restic': None}
    with pytest.raises(RuntimeError, match='require restic'):
        native_restic()


@pytest.mark.parametrize('fault', ['relative', 'missing', 'nonexecutable', 'hash-without-path'])
def test_invalid_explicit_dependency_never_falls_back(tmp_path, monkeypatch, fault):
    fallback = executable(tmp_path/'path/restic')
    monkeypatch.setenv('PATH', str(fallback.parent))
    selected = tmp_path/'selected'
    if fault == 'relative':
        monkeypatch.setenv('LATTICE_QUALIFICATION_RESTIC', 'relative/restic')
    elif fault == 'hash-without-path':
        monkeypatch.setenv('LATTICE_QUALIFICATION_RESTIC_SHA256', 'a'*64)
    else:
        monkeypatch.setenv('LATTICE_QUALIFICATION_RESTIC', str(selected))
        if fault == 'nonexecutable':
            selected.write_bytes(b'not executable')
            selected.chmod(0o600)
    with pytest.raises((ValueError, OSError)):
        native_restic()


def test_source_check_cache_changes_when_same_executable_path_changes(tmp_path, monkeypatch):
    binary = executable(tmp_path/'bin/restic')
    monkeypatch.setenv('LATTICE_QUALIFICATION_RESTIC', str(binary))
    source = tmp_path/'source'
    source.mkdir()
    subprocess.run(['git', 'init', '-q', str(source)], check=True)
    (source/'code.py').write_text('value = 1\n')
    subprocess.run(['git', 'add', 'code.py'], cwd=source, check=True)
    before = verification_binding(source, ('code.py',))
    binary.write_bytes(b'#!/bin/sh\nexit 1\n')
    after = verification_binding(source, ('code.py',))
    assert before['source'] == after['source']
    assert before['environment'] == after['environment']
    assert before['native_test_dependencies'] != after['native_test_dependencies']
    assert before != after
