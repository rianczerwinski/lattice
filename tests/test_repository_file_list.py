"""Literal membership and restart boundaries, using planted native readback."""
from pathlib import Path
import pytest
from lattice import snapshot_repository as sr
from lattice.canonical import canonical_bytes
from test_repository_admission_performance import repository, inputs


def test_exact_persisted_membership_and_constant_argv(tmp_path, monkeypatch):
    repo, native = repository(tmp_path, batch_files=8192)
    data = inputs(tmp_path, 1)
    # A shared planted source exercises maximum-length transport metadata.
    raw_input = next(iter(data.values()))
    data = {f'{i:0128d}': raw_input for i in range(8192)}
    original = repo.run
    barriers = []
    def barrier(root, paths, directories):
        barriers.append(set(paths))
    monkeypatch.setattr(sr, 'sync_checkpoint', barrier)
    def run(args, **kw):
        if args[0] == 'backup':
            assert len(args) == 14  # independent of member count
            assert '--' not in args and '--files-from-verbatim' not in args
            path = Path(args[args.index('--files-from-raw') + 1])
            assert path.parent == tmp_path/'batch-exact'
            expected = [n.encode('ascii') for n in sorted(data)] + [b'batch.json']
            assert path.read_bytes().split(b'\0') == expected + [b'']
            assert len(set(expected)) == 8193
            binding = sr.document(path.parent/'file-list.json')
            assert binding['member_count'] == 8193
            assert binding['byte_count'] == len(path.read_bytes())
            assert binding['sha256'] == sr.sha(path.read_bytes())
            assert binding['intent_sha256'] == sr.sha((path.parent/'intent.json').read_bytes())
            assert {path,path.parent/'file-list.json',kw['cwd']/'batch.json'} <= barriers[-1]
            (kw['cwd']/'unlisted').write_bytes(b'excluded')
        return original(args, **kw)
    repo.run = run
    receipt = repo.admit('exact', data)
    payload = native.snapshots[receipt['snapshot']]['payload']
    assert set(payload) == set(data) | {'batch.json'}
    assert sum(c[0]=='dump' for c in native.calls) == 1
    assert sum(c[0]=='restore' for c in native.calls) == 1


@pytest.mark.parametrize('name', ['line\nbreak', 'carriage\rreturn', 'nul\0name', 'café', '\udcff',
                                  '../escape', '/absolute', 'glob*', '#comment', ' spaces ',
                                  'batch.json', '.staging-candidates'])
def test_invalid_or_reserved_names_rejected_before_native(tmp_path, name):
    repo, native = repository(tmp_path)
    source = next(iter(inputs(tmp_path,1).values()))
    with pytest.raises(ValueError, match='invalid logical admission'):
        repo.admit('invalid', {name:source})
    assert not native.calls


@pytest.mark.parametrize('defect', ['newline','crlf','encoding','truncated','duplicate','extra','missing','binding','symlink'])
def test_resume_rejects_transport_drift_before_native(tmp_path, monkeypatch, defect):
    repo, native = repository(tmp_path)
    data = inputs(tmp_path)
    def fail(*_): raise InterruptedError('barrier')
    monkeypatch.setattr(sr,'sync_checkpoint',fail)
    with pytest.raises(InterruptedError): repo.admit('resume',data)
    work=tmp_path/'batch-resume'; path=work/'files.raw'; raw=path.read_bytes()
    if defect=='binding': (work/'file-list.json').write_bytes(b'{}')
    elif defect=='symlink':
        path.rename(work/'retained.raw'); path.symlink_to(work/'retained.raw')
    else:
        changes={'newline':raw.replace(b'\0',b'\n'), 'crlf':raw.replace(b'\0',b'\r\n'),
                 'encoding':b'\xff'+raw[1:], 'truncated':raw[:-1],
                 'duplicate':raw+raw.split(b'\0')[0]+b'\0', 'extra':raw+b'extra\0',
                 'missing':b'\0'.join(raw.split(b'\0')[1:])}
        path.write_bytes(changes[defect])
    native.calls.clear()
    second,_=repository(tmp_path,transport=native)
    with pytest.raises(OSError): second.admit('resume',data)
    assert not native.calls
    assert not (work/'receipt.json').exists()


@pytest.mark.parametrize('boundary', ['barrier','native-ack','receipt'])
def test_restart_reuses_exact_unit_and_list(tmp_path, monkeypatch, boundary):
    repo,native=repository(tmp_path)
    data=inputs(tmp_path)
    barrier=sr.sync_checkpoint
    def fail(*_): raise InterruptedError(boundary)
    if boundary=='barrier': monkeypatch.setattr(sr,'sync_checkpoint',fail)
    if boundary=='native-ack': repo.fault=fail
    with pytest.raises(InterruptedError):
        repo.admit('resume',data,on_verified=fail if boundary=='receipt' else None)
    path=tmp_path/'batch-resume'/'files.raw'; before=(path.stat().st_ino,path.read_bytes())
    monkeypatch.setattr(sr,'sync_checkpoint',barrier)
    second,_=repository(tmp_path,transport=native)
    # No access to original source is needed at these recovery boundaries.
    unavailable={n:(tmp_path/'absent',h,size) for n,(_,h,size) in data.items()}
    receipt=second.admit('resume',unavailable)
    assert (path.stat().st_ino,path.read_bytes())==before
    assert sum(c[0]=='backup' for c in native.calls)==1
    assert sum(c[0]=='restore' for c in native.calls)==1
    assert set(receipt['files'])==set(data)


def test_default_cap_unchanged_and_explicit_cap_enforced(tmp_path):
    assert sr.RepositoryLimits().batch_files==2048
    assert sr.RepositoryLimits().batch_bytes==67108864
    repo,native=repository(tmp_path,batch_files=2)
    with pytest.raises(sr.SnapshotResourceRefusal):repo.admit('limit',inputs(tmp_path,3))
    assert not native.calls


def test_native_membership_corruption_cannot_publish(tmp_path):
    repo,native=repository(tmp_path)
    native.defect='missing'
    with pytest.raises(sr.RepositoryIntegrityError,match='membership differs'):
        repo.admit('missing',inputs(tmp_path))
    assert not (tmp_path/'batch-missing'/'receipt.json').exists()


def test_small_literal_membership(tmp_path):
    repo,native=repository(tmp_path)
    source=next(iter(inputs(tmp_path,1).values()))
    data={name:source for name in ['-leading', '.dot', '_literal-9.0']}
    receipt=repo.admit('literal',data)
    assert (tmp_path/'batch-literal'/'files.raw').read_bytes()==b'-leading\0.dot\0_literal-9.0\0batch.json\0'
    assert set(native.snapshots[receipt['snapshot']]['payload'])==set(data)|{'batch.json'}


def test_completed_receipt_does_not_waive_transport_binding(tmp_path):
    repo,native=repository(tmp_path)
    data=inputs(tmp_path)
    repo.admit('complete',data)
    (tmp_path/'batch-complete'/'files.raw').write_bytes(b'forged\0')
    native.calls.clear()
    with pytest.raises(OSError,match='file list differs'):repo.admit('complete',data)
    assert not native.calls
