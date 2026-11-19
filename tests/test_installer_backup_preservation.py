"""Pinned backup preservation regressions; launchd is a controlled double."""
from contextlib import ExitStack, closing, nullcontext
import json
import os
from pathlib import Path
import plistlib
import sqlite3
import subprocess
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import pytest
from ops import install as i
from ops import installer_backup_preservation as p


def test_darwin_fixture_keeps_the_native_interpreter_platform(tmp_path, monkeypatch):
    monkeypatch.setattr(sys, 'platform', 'linux')
    case = Publication('test_success_and_explicitly_unloaded_backup')
    case.fixture_root = tmp_path
    try:
        case.setUp()
        assert sys.platform == 'linux'
        assert i.sys.platform == 'darwin'
    finally:
        case.doCleanups()


class Publication(unittest.TestCase):
    @pytest.fixture(autouse=True)
    def isolate(self, tmp_path, monkeypatch):
        self.fixture_root = tmp_path.resolve()
        monkeypatch.setattr(i, 'git_revision', lambda _: 'a'*40)

    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.root = self.fixture_root / 'publication'
        self.root.mkdir(parents=True)
        for key, value in dict(DEFAULT_DATA_ROOT=self.root/'data', VERSIONS_ROOT=self.root/'versions',
                CURRENT_LINK=self.root/'current', PREVIOUS_LINK=self.root/'previous', SHIM=self.root/'lattice',
                LAUNCH_AGENTS=self.root/'agents', LOG_ROOT=self.root/'logs', AXISVI_ROOT=self.root/'axis').items():
            self.mock(i, key, value)
        i.DEFAULT_DATA_ROOT.mkdir()
        i.LAUNCH_AGENTS.mkdir()
        self.old, self.new = i.VERSIONS_ROOT/'old', i.VERSIONS_ROOT/'new'
        for runtime in (self.old, self.new):
            (runtime/'.venv/bin').mkdir(parents=True)
            (runtime/'.venv/bin/python').write_bytes(b'exact synthetic interpreter')
            (runtime/'runtime.json').write_text(json.dumps(dict(runtime_id=runtime.name, module_locations={}, source_trees={})))
            (runtime/'scheduled-backup.json').write_text('exact synthetic schedule')
            home = runtime/'scheduled-backup/generation'
            home.mkdir(parents=True)
            for name in ('lattice_backup.py', 'storage.py', 'operator.json'):
                (home/name).write_text('exact synthetic '+name)
        i.CURRENT_LINK.symlink_to(self.old)
        i.SHIM.write_bytes(b'exact prior shim')
        self.backup = i.LAUNCH_AGENTS/(i.BACKUP_LABEL+'.plist')
        self.service = i.LAUNCH_AGENTS/(i.SERVICE_LABEL+'.plist')
        self.mock(i, 'scheduled_components', lambda runtime: dict(home=runtime/'scheduled-backup/generation',
            files={n:'bound' for n in ('lattice_backup.py','storage.py','operator.json')}))
        self.mock(i, 'installed_tree_inventories', lambda _locations: {})
        self.mock(i, 'required_binary', lambda _name: Path('/synthetic/outport'))
        self.mock(i, 'runtime_path', lambda: '/synthetic/path')
        self.mock(i, 'installed_runtime_version', lambda _target: '0.3.1')
        # Select the controlled publication backend without changing the real
        # interpreter or other modules' durability/OS decisions. These tests
        # prove pinned-component preservation, not Darwin drive-cache flushes.
        self.mock(i, 'sys', SimpleNamespace(**{**vars(sys), 'platform': 'darwin'}))
        self.mock(i, 'sync_file', os.fsync)
        self.payload = i.plist_payload(i.BACKUP_LABEL, backup=True, target=self.old)
        self.backup.write_bytes(plistlib.dumps(self.payload))
        self.backup.chmod(0o640)
        self.service.write_bytes(plistlib.dumps(i.plist_payload(
            i.SERVICE_LABEL, backup=False, runtime_id=self.old.name)))
        self.loaded = True
        self.mock(i, '_job_loaded', lambda label: True if label == i.SERVICE_LABEL else self.loaded)
        self.mock(p, '_print', self.launch_print)
        self.events = []
        self.mock(i, 'reload_job', lambda label, path: self.events.append(('reload', label)))
        self.mock(i, 'unload_job', lambda label: self.events.append(('unload', label)))
        self.mock(i, 'verify_live_service', lambda runtime, version, **kw: self.events.append(('ready', runtime)))

    def mock(self, target, key, value):
        self.stack.enter_context(patch.object(target, key, value))

    def launch_print(self, _i, target):
        if target == f'gui/{os.getuid()}':
            return subprocess.CompletedProcess([], 0, b'domain exists', b'')
        if not self.loaded:
            return subprocess.CompletedProcess([], 113, b'',
                f'Bad request.\nCould not find service "{i.BACKUP_LABEL}" in domain for user gui: {os.getuid()}\n'.encode())
        payload = self.payload
        out = f'{target} = {{\n\tpath = {self.backup}\n\tprogram = {payload["ProgramArguments"][0]}\n'
        out += '\targuments = {\n' + ''.join('\t\t'+x+'\n' for x in payload['ProgramArguments']) + '\t}\n'
        out += '\tworking directory = '+payload['WorkingDirectory']+'\n\tenvironment = {\n'
        out += ''.join('\t\t'+k+' => '+v+'\n' for k,v in payload['EnvironmentVariables'].items())+'\t}\n}\n'
        return subprocess.CompletedProcess([], 0, out.encode(), b'')

    def prior(self):
        return i.capture_publication_state(publication_mode=p.MODE)

    def assert_untouched(self, prior):
        self.assertEqual(i._file_state(self.backup), prior.backup_plist)
        self.assertEqual(self.loaded, prior.backup_loaded)
        self.assertFalse(any(label == i.BACKUP_LABEL for _, label in self.events))
        i.verify_preserved_backup(prior)

    def test_success_and_explicitly_unloaded_backup(self):
        for loaded in (True, False):
            self.loaded = loaded
            prior = self.prior()
            i.install_launchd(self.new, preserved=prior)
            self.assert_untouched(prior)
            self.assertEqual(plistlib.loads(self.service.read_bytes())['EnvironmentVariables']['LATTICE_RUNTIME_ID'], 'new')

    def test_failure_restore_and_restart_never_touch_backup(self):
        prior = self.prior()
        def fail(label, path):
            self.events.append(('reload',label))
            raise RuntimeError('service bootstrap failed')
        with patch.object(i,'reload_job',fail), self.assertRaisesRegex(RuntimeError,'bootstrap'):
            i.install_launchd(self.new, preserved=prior)
        i.restore_publication_state(prior)
        self.assert_untouched(prior)
        self.assertEqual(self.service.read_bytes(), prior.service_plist.content)
        self.assertEqual(i.CURRENT_LINK.resolve(),self.old)

    def test_missing_plist_refuses_even_when_job_is_loaded(self):
        self.mock(i,'_file_state',lambda _path:None)
        with self.assertRaisesRegex(RuntimeError,'recoverable pinned'):
            self.prior()
        self.assertEqual(self.events,[])

    def test_bad_plist_and_loaded_arguments_refuse_before_mutation(self):
        self.payload['ProgramArguments'][1] = '/unbound/wrapper.py'
        with self.assertRaisesRegex(RuntimeError,'arguments differ'):
            self.prior()
        self.assertEqual(self.events,[])

    def test_unknown_loaded_state_and_missing_domain_refuse(self):
        for stderr in (b'Operation not permitted', f'Could not find service "{i.BACKUP_LABEL}" in domain for user gui: {os.getuid()}\n'.encode()):
            self.mock(p,'_print',lambda *_:subprocess.CompletedProcess([],113,b'',stderr))
            with self.assertRaisesRegex(RuntimeError,'unobservable'):
                self.prior()
        self.assertEqual(self.events,[])

    def test_component_or_loaded_state_drift_refuses_recovery_before_mutation(self):
        prior = self.prior()
        for change in ('loaded','storage'):
            if change == 'loaded':
                self.loaded = False
            else:
                self.loaded = True
                (self.old/'scheduled-backup/generation/storage.py').write_text('changed')
            with self.assertRaisesRegex(RuntimeError,'changed'):
                i.restore_publication_state(prior)
            self.assertEqual(self.events,[])

    def test_paired_publication_and_recovery_still_replace_backup(self):
        prior = i.capture_publication_state()
        i.install_launchd(self.new)
        self.assertEqual(plistlib.loads(self.backup.read_bytes())['EnvironmentVariables']['LATTICE_RUNTIME_ID'],'new')
        i.restore_publication_state(prior)
        self.assertEqual(self.backup.read_bytes(),prior.backup_plist.content)
        self.assertEqual(sum(label == i.BACKUP_LABEL for _,label in self.events),2)

    def test_database_restore_failure_retains_mode_and_never_stops_backup(self):
        prior=self.prior()
        self.mock(i,'rollback_section',nullcontext)
        self.mock(i,'candidate_writer_exclusion',nullcontext)
        self.mock(i,'upgrade_quiescence',nullcontext)
        def broken(_):
            raise RuntimeError('restore interrupted')
        self.mock(i,'restore_upgrade_database',broken)
        i.write_maintenance_record(phase='migrating',prior=prior,snapshot=self.root/'image',target=self.new,target_version='0.3.1')
        with self.assertRaisesRegex(RuntimeError,'restore interrupted'):
            i.recover_maintenance()
        self.assert_untouched(prior)
        self.assertEqual(i.read_maintenance_record()['phase'],'restoring')
        self.assertEqual(i.read_maintenance_record()['publication_mode'],p.MODE)

    def test_false_outcome_refuses_selector_and_startup(self):
        prior=self.prior()
        self.mock(i,'migrate_database_for_publication',lambda *a,**kw:None)
        self.mock(i,'install_links',lambda _:self.fail('false oracle reached selector'))
        class Permit:
            def verify_outcome(inner):
                raise RuntimeError('original row/schema mismatch')
        with self.assertRaisesRegex(RuntimeError,'row/schema mismatch'):
            i.publish_runtime(self.new,prior=prior,record=True,migration_permit=Permit())
        self.assertEqual(self.events,[])
        self.assertEqual(i.read_maintenance_record()['publication_mode'],p.MODE)

    def test_service_only_refuses_general_and_old_schema_before_admission(self):
        self.mock(i,'preflight_upgrade_schema',lambda _:None)
        self.mock(i,'prepare_upgrade_admission',lambda *a:self.fail('unsupported route held admissions'))
        with closing(sqlite3.connect(i.DEFAULT_DATA_ROOT/'lattice.sqlite3')) as db:
            db.execute('CREATE TABLE schema_migrations(version INTEGER)')
            db.execute('INSERT INTO schema_migrations VALUES(16)')
            db.commit()
        with self.assertRaisesRegex(RuntimeError,'same-schema 17'):
            i.perform_upgrade(self.new,rollback_snapshot=None,verify_candidate=lambda *_:None,before_cutover=lambda:None,publication_mode=p.MODE)
        self.assertEqual(self.events,[])
