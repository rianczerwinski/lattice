"""Portable regression for review75's managed restore handover defect.

Synthetic executable routes exercise the actual dispatcher and install_links;
the native historical archive/restore proof remains independently retained.
"""
import hashlib
import importlib.util
import inspect
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import time
import unittest
import uuid
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import lattice
lattice.__path__.insert(0, str(ROOT / 'lattice'))
from lattice import historical_cli as bridge

RUN = Path(os.environ.get('LATTICE_TEST_EVIDENCE_ROOT', ROOT / 'dev/historical-custody-tests')) / ('handoff-' + time.strftime('%Y%m%dT%H%M%S') + '-' + uuid.uuid4().hex[:6])
RUN.mkdir(parents=True)


def load_installer():
    name = 'historical_handoff_' + uuid.uuid4().hex
    spec = importlib.util.spec_from_file_location(name, ROOT / 'ops/install.py')
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


class HistoricalHandoff(unittest.TestCase):
    def setUp(self):
        self.home = RUN / self._testMethodName
        self.home.mkdir()
        self.i = load_installer()
        self.shim = self.home / 'lattice'
        self.current = self.home / 'current'
        self.previous = self.home / 'previous'
        entry = self.home / 'entry.py'
        entry.write_text('print("retained-restore")\n')
        fallback = self.home / 'fallback'
        fallback.write_text('#!/bin/sh\nexec ' + shlex.quote(str(self.current / '.venv/bin/lattice')) + ' "$@"\n')
        fallback.chmod(0o755)
        base, overlay = self.home / 'base', self.home / 'overlay'
        base.mkdir()
        overlay.mkdir()
        validator = Path(bridge.__file__).resolve()
        delivery = {'contract_version': 'LatticeHistoricalCLIDelivery/2.0',
                    'entry': str(entry), 'fallback': str(fallback), 'validator': str(validator),
                    'base_package': str(base), 'overlay_package': str(overlay),
                    'base_python_members': [], 'overlay_python_members': [],
                    'python_route': sys.executable, 'axisvi_root': str(self.home),
                    'outport_bin': '/synthetic/not-executed',
                    'sources': [{'ref': str(p), 'revision': None, 'sha256': hashlib.sha256(p.read_bytes()).hexdigest()}
                                for p in (entry, fallback, validator)]}
        self.document = self.home / 'delivery.json'
        self.document.write_text(json.dumps(delivery))
        self.digest = hashlib.sha256(self.document.read_bytes()).hexdigest()
        self.body = bridge.dispatcher(self.document, self.digest, delivery)
        self.shim.write_bytes(self.body)
        self.shim.chmod(0o755)
        self.entry = entry
        self.scope = patch.multiple(self.i, SHIM=self.shim, CURRENT_LINK=self.current, PREVIOUS_LINK=self.previous)
        self.scope.start()
        self.addCleanup(self.scope.stop)
        self.outport = patch.object(self.i, 'required_binary', return_value=Path('/synthetic/outport'))
        self.outport.start()
        self.addCleanup(self.outport.stop)

    def target(self, name):
        target = self.home / name
        binary = target / '.venv/bin/lattice'
        binary.parent.mkdir(parents=True)
        binary.write_text('#!/bin/sh\nprintf "%s\\n" ' + shlex.quote(name) + '\n')
        binary.chmod(0o755)
        return target

    def assert_handover(self, function):
        for name in ('runtime-a', 'runtime-b'):
            target = self.target(name)
            function(target)
            self.assertEqual(self.shim.read_bytes(), self.body)
            self.assertEqual(self.current.resolve(), target)
            for args, expected in ((['restore', '--help'], 'retained-restore\n'), (['status'], name + '\n')):
                result = subprocess.run([str(self.shim), *args], capture_output=True, text=True, timeout=10)
                self.assertEqual((result.returncode, result.stdout), (0, expected), result.stderr)
        self.assertEqual(self.previous.resolve(), self.home / 'runtime-a')

    def test_01_exact_dispatcher_survives_two_upgrades_and_routes_follow_current(self):
        self.assert_handover(self.i.install_links)

    def test_02_forged_marker_and_changed_dependency_refuse_before_selectors(self):
        target = self.target('candidate')
        self.entry.write_text('changed dependency\n')
        with self.assertRaisesRegex(ValueError, 'dependency drift'):
            self.i.install_links(target)
        self.assertFalse(self.current.is_symlink())
        self.assertFalse(self.previous.is_symlink())
        self.assertEqual(self.shim.read_bytes(), self.body)
        self.shim.write_bytes(('#!/bin/sh\n' + bridge.MARKER + '\n').encode())
        before = self.shim.read_bytes()
        with self.assertRaisesRegex(ValueError, 'delivery header'):
            self.i.install_links(target)
        self.assertEqual(self.shim.read_bytes(), before)
        self.assertFalse(self.current.is_symlink())

    def test_03_marker_retention_without_byte_retention_wrong_variant_is_detected(self):
        source = inspect.getsource(self.i.install_links)
        needle = 'retained if retained is not None else shim_payload()'
        self.assertIn(needle, source)
        wrong = source.replace(needle, 'shim_payload()')
        (self.home / 'overwrite-mutant.py').write_text(wrong)
        namespace = dict(self.i.__dict__)
        exec(compile(wrong, 'overwrite-mutant', 'exec'), namespace)
        with self.assertRaises(AssertionError):
            self.assert_handover(namespace['install_links'])


if __name__ == '__main__':
    print('RETAINED_RUN=' + str(RUN), flush=True)
    unittest.main(verbosity=2)
