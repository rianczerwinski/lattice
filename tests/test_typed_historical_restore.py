"""Only the installed restore owner can materialize a typed old address."""
from contextlib import contextmanager
import io
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from lattice import cli, diagnostics, snapshot
from test_historical_archive_alias import write_archive_alias


@pytest.mark.parametrize('fault', [None, 'header', 'materializer-exit', 'reader-exit', 'destination-race', 'local'])
def test_native_cli_typed_restore_uses_exact_scope_before_publication(lattice_env, tmp_path, monkeypatch, capsys, fault):
    cfg = lattice_env['config']
    expected = diagnostics.assess_data_root(cfg.data_root)['state_digest']
    original = snapshot.create_snapshot(cfg.data_root, reason='typed native restore', source_revision='synthetic',
                                        schema_version=None, state_digest=expected)
    header = (original / 'snapshot.json').read_bytes()
    alias = write_archive_alias(cfg.backups, original, header)
    case_root = tmp_path / 'operator'
    case_root.mkdir()
    restored = case_root / 'native-destination'
    raw = original if fault == 'local' else original.rename(case_root / 'independent-raw')
    if fault == 'header':
        (raw / 'snapshot.json').write_bytes(header + b'\n')
    calls = []
    authority = object()

    @contextmanager
    def member(path):
        assert path == 'snapshot.json'
        yield io.BytesIO(header)

    session = SimpleNamespace(original_root=original, receipt_digest=alias['receipt_sha256'], open_member=member)

    @contextmanager
    def owner_archive(ref, digest, *, authorized_scope, lease_fds):
        assert (ref, digest) == (Path(alias['receipt_ref']), alias['receipt_sha256'])
        assert authorized_scope is authority and lease_fds == (7,)
        calls.append('open selected archive')
        yield session
        assert not restored.exists() or fault == 'destination-race'
        calls.append('native reader closed')
        if fault == 'reader-exit':
            raise OSError('native archive could not settle')

    @contextmanager
    def materialize(opened):
        assert opened is session
        calls.append('open exact materialization')
        yield raw
        assert not restored.exists(), 'typed destination escaped before materializer settlement'
        if fault == 'destination-race':
            restored.mkdir()
            (restored / 'owned').write_text('unrelated destination')
        if fault == 'materializer-exit':
            raise OSError('archive materialization could not settle')
        calls.append('materializer closed')

    @contextmanager
    def owner(selected, destination, *, inherited_fds):
        assert selected.original_address == original and selected.receipt_sha256 == alias['receipt_sha256']
        assert destination == restored and not inherited_fds
        calls.append('admit owner capacity')
        yield SimpleNamespace(open_archive=owner_archive, materialize=materialize, reader_sha256=alias['reader_sha256'],
                              authorized_scope=authority, lease_fds=(7,))
        assert restored.is_dir()
        calls.append('release owner capacity')

    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: cfg)
    with pytest.raises(SystemExit) as result:
        cli.main(['restore', str(original), '--to', str(restored), '--json'], archive_operation=owner)
    output = capsys.readouterr()
    if fault in (None, 'local'):
        assert result.value.code == 0
        report = json.loads(output.out)
        assert report['source_snapshot'] == str(original)
        assert report['state_digest'] == expected == diagnostics.assess_data_root(restored)['state_digest']
        assert not list(case_root.glob('.native-destination.typed-restore-*'))
        if fault == 'local':
            assert report['backend'] == 'filesystem' and not calls
        else:
            assert report['backend'] == 'typed-archive-filesystem'
            assert report['recovery_boundary']['receipt_sha256'] == alias['receipt_sha256']
            assert calls == ['admit owner capacity', 'open selected archive', 'open exact materialization',
                             'materializer closed', 'native reader closed', 'release owner capacity']
    else:
        reasons = {'header': 'header differs from its exact original', 'materializer-exit': 'materialization could not settle',
                   'reader-exit': 'native archive could not settle', 'destination-race': 'File exists'}
        assert result.value.code == 1 and reasons[fault] in output.err and not output.out
        if fault == 'destination-race':
            assert list(restored.iterdir()) == [restored / 'owned']
            assert (restored / 'owned').read_text() == 'unrelated destination'
        else:
            assert not restored.exists()
        if fault == 'header':
            assert not list(case_root.glob('.native-destination.typed-restore-*'))
        else:
            assert len(list(case_root.glob('.native-destination.typed-restore-*'))) == 1
