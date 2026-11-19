"""Interrupted original-manifest publication must remain retryable (review80).

Only the publication boundary is real here. Native archive/validation and the
consumer census are substituted; their accepted native evidence is separate.
"""
from contextlib import ExitStack
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import stat
import sys
import time
import unittest
import uuid
from unittest.mock import patch
import pytest
from ops.source_verification import historical_test_entry

ROOT = Path(__file__).resolve().parents[1]
ENTRY = historical_test_entry()
RUN = Path(os.environ.get('LATTICE_TEST_EVIDENCE_ROOT', ROOT / 'dev/historical-custody-tests')) / ('registration-' + time.strftime('%Y%m%dT%H%M%S') + '-' + uuid.uuid4().hex[:6])
spec = importlib.util.spec_from_file_location('registration_under_test', ENTRY)
registration = importlib.util.module_from_spec(spec)
spec.loader.exec_module(registration)


class AtomicManifest(unittest.TestCase):
    @pytest.fixture(autouse=True)
    def isolate(self, tmp_path, monkeypatch):
        if not os.environ.get('LATTICE_TEST_EVIDENCE_ROOT'):
            monkeypatch.setitem(globals(), 'RUN', tmp_path/'historical-registration')
        RUN.mkdir(parents=True, exist_ok=True)

    def setUp(self):
        self.home = RUN / self._testMethodName
        self.source = self.home / 'data/backups/20261002T120503-00779a5a-81e'
        self.source.mkdir(parents=True)
        self.content = b'{"bound-manifest":"' + b'a' * 8192 + b'"}\n'
        (self.source / 'snapshot.json').write_bytes(self.content)
        self.work = self.home / 'operation'
        self.work.mkdir()
        self.manifest = self.work / 'original-manifest.json'
        self.password = self.work / 'recovery.password'
        self.password.write_bytes(b'synthetic-test-only')
        self.password.chmod(0o600)
        self.repository = self.home / 'repository'
        (self.repository / 'keys').mkdir(parents=True)
        (self.repository / 'keys/key').write_bytes(b'synthetic-encrypted-key')
        h = registration.h
        self.plan = {'source': str(self.source), 'repository': str(self.repository),
                     'python': h.binding(Path(sys.executable).resolve()),
                     'manifest': h.binding(self.source / 'snapshot.json')}
        for name in ('plan', 'inventory', 'archive', 'validation'):
            (self.work / (name + '.json')).write_text(json.dumps({'synthetic': name}))
        self.before = {p: p.read_bytes() for p in self.work.glob('*.json')}
        self.alias = self.home / 'data/acceptance/historical-custody/addresses' / (hashlib.sha256(os.fsencode(self.source)).hexdigest() + '.json')
        self.scope = ExitStack()
        self.addCleanup(self.scope.close)
        rows = [{'id': 'a' * 64, 'paths': [str(self.source)],
                 'tags': ['lattice-historical-unit:' + h.ev.sha256(self.work / 'plan.json')]}]
        for item in (patch.object(h, 'load', return_value=self.plan),
                     patch.object(registration.oracle, 'receipt', return_value={'snapshot': 'a' * 64}),
                     patch.object(registration.oracle, 'compare'), patch.object(h, 'no_consumers'),
                     patch.object(h, 'call', return_value=json.dumps(rows))):
            self.scope.enter_context(item)

    def register(self):
        return registration.register(self.work, self.password)

    def assert_bound_success(self):
        result = self.register()
        self.assertEqual(self.manifest.read_bytes(), self.content)
        self.assertEqual(stat.S_IMODE(self.manifest.stat().st_mode), 0o600)
        value = json.loads(self.alias.read_bytes())
        self.assertEqual(value['bindings']['manifest']['sha256'], self.plan['manifest']['sha256'])
        self.assertEqual(value['bindings']['helper']['ref'], str(registration.h.HERE / 'history.py'))
        self.assertEqual(value['original_address'], str(self.source))
        self.assertFalse(value['retirement_authorized'])
        for path, content in self.before.items():
            self.assertEqual(path.read_bytes(), content)
        before = (self.manifest.stat().st_ino, self.alias.read_bytes())
        self.assertEqual(self.register(), result)
        self.assertEqual((self.manifest.stat().st_ino, self.alias.read_bytes()), before)

    @unittest.skipUnless(hasattr(os, 'fork'), 'process-loss boundary requires fork')
    def test_01_death_during_write_leaves_no_final_manifest_and_retry_succeeds(self):
        original_open = Path.open
        manifest = self.manifest

        class InterruptedWriter:
            def __init__(self, stream):
                self.stream = stream
            def __enter__(self):
                return self
            def __exit__(self, *args):
                self.stream.close()
            def write(self, content):
                self.stream.write(content[:17])
                self.stream.flush()
                os.fsync(self.stream.fileno())
                os._exit(73)

        def interrupt(path, mode='r', *args, **kwargs):
            stream = original_open(path, mode, *args, **kwargs)
            if mode == 'xb' and path.parent == manifest.parent:
                return InterruptedWriter(stream)
            return stream

        child = os.fork()
        if child == 0:
            with patch.object(Path, 'open', interrupt):
                self.register()
            os._exit(74)
        _, status = os.waitpid(child, 0)
        self.assertEqual(os.waitstatus_to_exitcode(status), 73, 'fault must reach the actual manifest write')
        self.assertFalse(self.manifest.exists(), 'incomplete bytes must never occupy the final address')
        self.assertFalse(self.alias.exists())
        remnants = list(self.work.glob('.original-manifest.json.*.tmp'))
        self.assertEqual(len(remnants), 1)
        self.assertEqual(remnants[0].read_bytes(), self.content[:17])
        self.assert_bound_success()
        self.assertEqual(remnants[0].read_bytes(), self.content[:17], 'retain interrupted evidence')

    def test_02_bytes_sync_precedes_exclusive_publication_then_directory_sync(self):
        init = registration.h.init
        real_sync, real_publish = os.fsync, init.publish_exclusive
        events = []

        def sync(fd):
            real_sync(fd)
            info = os.fstat(fd)
            events.append(('directory' if stat.S_ISDIR(info.st_mode) else 'file', info.st_ino))

        def interrupt(temporary, destination):
            self.assertEqual(temporary.read_bytes(), self.content)
            self.assertEqual(events, [('file', temporary.stat().st_ino)])
            self.assertEqual(destination, self.manifest)
            self.assertFalse(destination.exists())
            raise InterruptedError('before exclusive publication')

        with patch.object(init.os, 'fsync', sync), patch.object(init, 'publish_exclusive', interrupt):
            with self.assertRaisesRegex(InterruptedError, 'before exclusive publication'):
                self.register()
        self.assertFalse(self.manifest.exists())
        self.assertFalse(self.alias.exists())
        events.clear()

        def publish(temporary, destination):
            if destination == self.manifest:
                self.assertEqual(events, [('file', temporary.stat().st_ino)])
            return real_publish(temporary, destination)

        with patch.object(init.os, 'fsync', sync), patch.object(init, 'publish_exclusive', publish):
            self.assert_bound_success()
        self.assertEqual(events[:2], [('file', self.manifest.stat().st_ino), ('directory', self.work.stat().st_ino)])

    def test_03_conflicting_existing_manifest_and_foreign_race_are_never_replaced(self):
        self.manifest.write_bytes(b'foreign-existing')
        with self.assertRaisesRegex(ValueError, 'retained manifest differs'):
            self.register()
        self.assertEqual(self.manifest.read_bytes(), b'foreign-existing')
        self.assertFalse(self.alias.exists())

    def test_04_source_drift_refuses_before_manifest_publication(self):
        (self.source / 'snapshot.json').write_bytes(b'drifted-source')
        with self.assertRaisesRegex(ValueError, 'original manifest changed'):
            self.register()
        self.assertFalse(self.manifest.exists())
        self.assertFalse(self.alias.exists())

    def test_05_exclusive_race_preserves_the_foreign_winner(self):
        init = registration.h.init
        real_publish = init.publish_exclusive

        def race(temporary, destination):
            destination.write_bytes(b'foreign-winner')
            return real_publish(temporary, destination)

        with patch.object(init, 'publish_exclusive', race):
            with self.assertRaises(FileExistsError):
                self.register()
        self.assertEqual(self.manifest.read_bytes(), b'foreign-winner')
        self.assertFalse(self.alias.exists())
        with self.assertRaisesRegex(ValueError, 'retained manifest differs'):
            self.register()


if __name__ == '__main__':
    RUN.mkdir(parents=True, exist_ok=True)
    print('RETAINED_RUN=' + str(RUN), flush=True)
    unittest.main(verbosity=2)
