"""Tiny source-only fixtures: actual installer, locks, publication and admission reader.

Native evidence and fresh-domain validator are planted at the reviewed C19
interface; these tests do not repeat or claim its native qualification.
"""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = next(parent for parent in Path(__file__).resolve().parents
            if (parent / 'lattice/production_writer_boundary.py').is_file())
sys.path.insert(0, str(ROOT))
from lattice import production_writer_boundary as reader
from lattice.installed_accounting import SOURCES


def ref(path):
    return dict(ref=str(path), revision=None, sha256=hashlib.sha256(path.read_bytes()).hexdigest())


def save(path, value):
    path.write_text(json.dumps(value, sort_keys=True))
    return ref(path)


class Interrupted(BaseException):
    pass


class TransitionChecks(unittest.TestCase):
    def setUp(self):
        self.home = Path(tempfile.mkdtemp(prefix=self._testMethodName + '-')).resolve()
        source = Path(os.environ.get('LATTICE_MARKER_INSTALLER', str(ROOT / 'ops/install.py')))
        spec = importlib.util.spec_from_file_location('candidate_install', source)
        self.install = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = self.install
        spec.loader.exec_module(self.install)
        self.install.DEFAULT_DATA_ROOT = self.home / 'installer'
        self.install.DEFAULT_DATA_ROOT.mkdir()
        self.install.capture_publication_state = lambda: self.install.PublicationState(None, None, None, None, None, False, False)
        self.install.installed_runtime_version = lambda target: 'fixture-only'
        self.roots = {key: self.home / key for key in ('worker_root', 'repository', 'control', 'kit')}
        for root in self.roots.values():
            root.mkdir()
        (self.roots['worker_root'] / 'worker.lock').write_bytes(b'')
        self.config = dict(control_root=str(self.roots['worker_root']),
            backend={key: str(self.roots[key]) for key in ('repository', 'control', 'kit')},
            closure_qualification=str(self.home / 'qualification.json'),
            writer_boundary=str(self.roots['worker_root'] / reader.MARKER))
        config_ref = save(self.home / 'configuration.json', self.config)
        legacy = save(self.home / 'legacy.json', dict(instances=[], retained_requests=[]))
        self.plan = dict(configuration=config_ref, runtime=str(Path(sys.prefix).parent.resolve()),
                         legacy_census=legacy)
        self.plan_path = self.home / 'plan.json'
        save(self.plan_path, self.plan)
        package = Path(reader.__file__).resolve().parent
        names = {name + '.py' for name in SOURCES} | {
            'production_writer_boundary.py', 'backup_operator.py', 'scheduled_settings.py',
            'backup_integrity.py', 'allocation_retirement.py', 'backup_worker.py',
            'launchd_backup.py', 'backup_finalization.py', 'installed_accounting.py'}
        domain = {key: str(self.roots[key]) for key in ('repository', 'control', 'worker_root')}
        domain.update(repository_identity=reader._identity(self.roots['repository']),
                      control_identity=reader._identity(self.roots['control']),
                      worker_identity=reader._identity(self.roots['worker_root'] / 'worker.lock', file=True))
        self.document = dict(contract_version='LatticeQuiescenceQualification/1.0', state='qualified',
            allocation_accounting=dict(domain=domain, production_basis=dict(inputs=self.plan),
                supported_writers=dict(mutation_boundary=reader.BOUNDARY,
                    threat_model='cooperative-supported-launchers', runtime=self.plan['runtime'],
                    package=str(package), configuration=config_ref,
                    sources={name: ref(package / name)['sha256'] for name in names},
                    paths={key: dict(path=str(root), identity=reader._identity(root)) for key, root in self.roots.items()})),
            generated_object=dict(sources=[config_ref, legacy]))
        validator_home = self.home / 'validator-sources'
        validator_home.mkdir()
        # Source identities for the explicit validator/replay doubles below.
        for name in ('validator.py', 'native_witnesses.py', 'evidence.py', 'initialize.py'):
            path = validator_home / name
            path.write_text('# Synthetic source binding for ' + name + '\n')
            self.document['generated_object']['sources'].append(ref(path))
        self.qualification = save(Path(self.config['closure_qualification']), self.document)
        self.validations = 0
        self.replays = 0
        def validate(document, plan):
            self.validations += 1
            self.assertEqual(document, self.document)
            self.assertFalse(any((root / reader.MARKER).exists() for root in self.roots.values()))
        def replay(plan):
            self.replays += 1
            self.assertEqual(plan, self.plan)
            return {'tiny': dict(store=dict(ledger=dict(registrations=[], integrity=[['ok']])),
                observation=dict(exclusion=dict(worker=True, repository=True)),
                loaded=['lattice.backup_operator'])}
        self.validator = SimpleNamespace(__file__=str(validator_home / 'validator.py'), validate=validate,
            NativeWitnesses=lambda: SimpleNamespace(replay=replay), CASES={'tiny': 'normal'})

    def call(self, **kwargs):
        return self.install.admit_production_writers(self.plan_path, self.qualification,
                                                     validator=self.validator, **kwargs)

    def test_interruptions_at_each_marker_then_resume_and_preserve_active_writes(self):
        # Each iteration has independent roots, lock identities and installer state.
        for boundary in range(1, 5):
            with self.subTest(marker=boundary):
                if boundary != 1:
                    self.setUp()
                def stop(index):
                    import fcntl
                    for path in (self.roots['worker_root'] / 'worker.lock', self.roots['repository']):
                        descriptor = os.open(path, os.O_RDONLY)
                        try:
                            with self.assertRaises(BlockingIOError):
                                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        finally:
                            os.close(descriptor)
                    # The actual reader must refuse each incomplete domain.
                    if index < 4:
                        with self.assertRaises(FileNotFoundError):
                            reader.admission(self.config, qualification=self.qualification)
                    else:
                        reader.admission(self.config, qualification=self.qualification)
                    if index == boundary:
                        raise Interrupted()
                with self.assertRaises(Interrupted):
                    self.call(fault=stop)
                self.assertEqual(sum((root / reader.MARKER).exists() for root in self.roots.values()), boundary)
                late = self.roots['repository'] / 'accepted-after-activation'
                if boundary == 4:
                    late.write_bytes(b'irreplaceable accepted write')
                result = self.call()
                self.assertEqual(result['reference'], self.qualification)
                self.assertEqual(self.validations, 1)
                self.assertFalse(self.install.maintenance_record_path().exists())
                if boundary == 4:
                    self.assertEqual(late.read_bytes(), b'irreplaceable accepted write')
                before = {root: (root / reader.MARKER).stat().st_ino for root in self.roots.values()}
                self.call()
                self.assertEqual(before, {root: (root / reader.MARKER).stat().st_ino for root in self.roots.values()})

    def test_wrong_reference_refused_before_writes(self):
        self.qualification = dict(self.qualification, sha256='0' * 64)
        with self.assertRaisesRegex(self.install.MaintenanceRecoveryRefused, 'bound bytes changed'):
            self.call()
        self.assertFalse(any((root / reader.MARKER).exists() for root in self.roots.values()))

    def test_transition_publishes_complete_domain(self):
        try:
            result = self.call()
        except FileNotFoundError as error:
            self.fail('publication left required marker absent: ' + str(error))
        self.assertEqual(result['reference'], self.qualification)
        self.assertEqual(sum((root / reader.MARKER).exists() for root in self.roots.values()), 4)

    def test_stale_admission_on_resume_refused(self):
        with self.assertRaises(Interrupted):
            self.call(fault=lambda index: (_ for _ in ()).throw(Interrupted()))
        Path(self.qualification['ref']).write_text('{}')
        with self.assertRaisesRegex(self.install.MaintenanceRecoveryRefused, 'bound bytes changed'):
            self.call()
        self.assertEqual(sum((root / reader.MARKER).exists() for root in self.roots.values()), 1)

    def test_missing_continuing_exclusion_refused(self):
        lease = self.install._ProductionExclusion(self.roots)
        with self.assertRaisesRegex(self.install.MaintenanceRecoveryRefused, 'exclusion is absent'):
            self.install._production_marker(self.roots['kit'] / reader.MARKER, self.qualification, lease)
        import fcntl
        with lease:
            fcntl.flock(lease.descriptors[0], fcntl.LOCK_UN)
            with self.assertRaisesRegex(self.install.MaintenanceRecoveryRefused, 'exclusion was released'):
                self.install._production_marker(self.roots['kit'] / reader.MARKER, self.qualification, lease)
        self.assertFalse((self.roots['kit'] / reader.MARKER).exists())

    def test_conflicting_marker_preserved(self):
        marker = self.roots['worker_root'] / reader.MARKER
        raw = b'{"qualification":{"wrong":true}}'
        marker.write_bytes(raw)
        with self.assertRaisesRegex(self.install.MaintenanceRecoveryRefused, 'partial markers lack'):
            self.call()
        self.assertEqual(marker.read_bytes(), raw)

    def test_lock_contention_refuses_before_validation(self):
        with self.install._ProductionExclusion(self.roots):
            with self.assertRaises(BlockingIOError):
                self.call()
        self.assertEqual(self.validations, 0)

    def test_normal_recovery_never_rolls_back_marker_transition(self):
        with self.assertRaises(Interrupted):
            self.call(fault=lambda index: (_ for _ in ()).throw(Interrupted()))
        with self.assertRaisesRegex(self.install.MaintenanceRecoveryRefused, 'rollback is forbidden'):
            self.install._recover_maintenance()

    def test_installed_source_drift_refused_by_actual_reader(self):
        name = next(iter(self.document['allocation_accounting']['supported_writers']['sources']))
        self.document['allocation_accounting']['supported_writers']['sources'][name] = '0' * 64
        self.qualification = save(Path(self.qualification['ref']), self.document)
        with self.assertRaisesRegex(OSError, 'source changed'):
            self.call()
        self.assertEqual(self.validations, 0)

    def test_visible_link_before_directory_sync_failure_resumes(self):
        real_sync = self.install.sync_directory
        def fail_once(path):
            if path == self.roots['worker_root'] and (path / reader.MARKER).exists():
                raise OSError('planted directory fsync failure')
            real_sync(path)
        with patch.object(self.install, 'sync_directory', fail_once):
            with self.assertRaisesRegex(OSError, 'directory fsync failure'):
                self.call()
        inode = (self.roots['worker_root'] / reader.MARKER).stat().st_ino
        with self.assertRaises(FileNotFoundError):
            reader.admission(self.config, qualification=self.qualification)
        self.call()
        self.assertEqual((self.roots['worker_root'] / reader.MARKER).stat().st_ino, inode)

    def test_changed_plan_on_partial_resume_refused(self):
        with self.assertRaises(Interrupted):
            self.call(fault=lambda index: (_ for _ in ()).throw(Interrupted()))
        self.plan_path.write_text('{}')
        with self.assertRaises(KeyError):
            self.call()
        self.assertEqual(sum((root / reader.MARKER).exists() for root in self.roots.values()), 1)

    def test_failed_retained_cleanup_refuses_remaining_publication(self):
        with self.assertRaises(Interrupted):
            self.call(fault=lambda index: (_ for _ in ()).throw(Interrupted()))
        def replay(plan):
            return {'tiny': dict(store={}, observation=dict(groups=['still-alive']), loaded=[])}
        self.validator.NativeWitnesses = lambda: SimpleNamespace(replay=replay)
        with self.assertRaisesRegex(self.install.MaintenanceRecoveryRefused, 'unfinished retained native lifecycle'):
            self.call()
        self.assertEqual(sum((root / reader.MARKER).exists() for root in self.roots.values()), 1)

    def test_validator_outside_sealed_closure_refused(self):
        self.document['generated_object']['sources'] = self.document['generated_object']['sources'][:2]
        self.qualification = save(Path(self.qualification['ref']), self.document)
        with self.assertRaisesRegex(self.install.MaintenanceRecoveryRefused, 'validator differs from sealed'):
            self.call()
        self.assertEqual(self.validations, 0)

    def test_conflicting_marker_during_resume_preserved(self):
        with self.assertRaises(Interrupted):
            self.call(fault=lambda index: (_ for _ in ()).throw(Interrupted()))
        marker = self.roots['repository'] / reader.MARKER
        raw = b'{"qualification":{"wrong":true}}'
        marker.write_bytes(raw)
        with self.assertRaisesRegex(self.install.MaintenanceRecoveryRefused, 'existing production marker differs'):
            self.call()
        self.assertEqual(marker.read_bytes(), raw)
        self.assertFalse((self.roots['control'] / reader.MARKER).exists())

    def test_file_sync_failure_keeps_final_marker_absent(self):
        marker = self.roots['kit'] / reader.MARKER
        with self.install._ProductionExclusion(self.roots) as lease:
            with patch.object(self.install, 'sync_file', side_effect=OSError('planted file fsync failure')):
                with self.assertRaisesRegex(OSError, 'file fsync failure'):
                    self.install._production_marker(marker, self.qualification, lease)
        self.assertFalse(marker.exists())

    def test_wrong_runtime_refused_by_actual_reader(self):
        self.document['allocation_accounting']['supported_writers']['runtime'] = '/wrong-runtime'
        self.qualification = save(Path(self.qualification['ref']), self.document)
        with self.assertRaisesRegex(OSError, 'runtime origin differs'):
            self.call()
        self.assertEqual(self.validations, 0)


if __name__ == '__main__':
    unittest.main(verbosity=2)
