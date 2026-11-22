"""Only the queued alias capture, derived status and prospective lifecycle seams."""
import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import unittest
import uuid
from types import SimpleNamespace, ModuleType
from unittest.mock import patch
import pytest
from ops.source_verification import historical_test_entry

ROOT = Path(__file__).resolve().parents[1]
ENTRY=historical_test_entry()
CODE=ENTRY.parent/'code'
sys.path.insert(0, str(CODE))
sys.path.insert(0, str(ENTRY.parent))
sys.path.insert(0, str(ROOT))
import history as h
import history_status as status
import register as registration
import lattice
lattice.__path__.insert(0, str(ROOT/'lattice'))
from lattice import historical_custody as resolver
from lattice.config import LatticeConfig
from lattice.store import LatticeStore, SCHEMA_VERSION
from lattice.snapshot import create_snapshot, restore_snapshot

RUN = Path(os.environ.get('LATTICE_TEST_EVIDENCE_ROOT', ROOT/'dev/historical-custody-tests'))/('closure-'+time.strftime('%Y%m%dT%H%M%S')+'-'+uuid.uuid4().hex[:6])


def save(path, value):
    path.write_text(json.dumps(value))


class Closure(unittest.TestCase):
    @pytest.fixture(autouse=True)
    def isolate(self, tmp_path, monkeypatch):
        # Passed pytest evidence is disposable; explicit retained script runs
        # keep their existing evidence route. Collection creates no files.
        if not os.environ.get('LATTICE_TEST_EVIDENCE_ROOT'):
            monkeypatch.setitem(globals(), 'RUN', tmp_path/'historical-closure')
        RUN.mkdir(parents=True, exist_ok=True)

    def test_01_actual_registration_address_survives_normal_snapshot_restore(self):
        config = LatticeConfig(data_root=RUN/'data', axisvi_root=None)
        store = LatticeStore(config)
        source = create_snapshot(config.data_root, reason='alias-capture-input', source_revision='synthetic', schema_version=SCHEMA_VERSION, state_digest=None)
        work = RUN/'register-operation'; work.mkdir()
        repository = RUN/'register-repository'; (repository/'keys').mkdir(parents=True)
        (repository/'keys/key').write_bytes(b'encrypted-test-key')
        password = work/'recovery.password'; password.write_bytes(b'private-synthetic'); password.chmod(0o600)
        for name in ('plan', 'inventory', 'archive', 'validation'):
            save(work/(name+'.json'), {'synthetic': name})
        plan = {'source': str(source), 'repository': str(repository), 'python': h.binding(Path(sys.executable).resolve()), 'manifest': h.binding(source/'snapshot.json')}
        tag = 'lattice-historical-unit:'+h.ev.sha256(work/'plan.json')
        with patch.object(registration.h, 'load', return_value=plan), patch.object(registration.oracle, 'receipt', return_value={'snapshot': 'a'*64}), patch.object(registration.oracle, 'compare'), patch.object(registration.h, 'no_consumers'), patch.object(registration.h, 'call', return_value=json.dumps([{'id':'a'*64, 'paths':[str(source)], 'tags':[tag]}])):
            result = registration.register(work, password)
        alias = Path(result['address_record'])
        self.assertEqual(alias, resolver.alias_path(config.backups, source))
        self.assertEqual(alias.parent, config.data_root/'acceptance/historical-custody/addresses')
        raw = alias.read_bytes()
        snapshot = create_snapshot(config.data_root, reason='alias-capture-check', source_revision='synthetic', schema_version=SCHEMA_VERSION, state_digest=None)
        target = RUN/'captured-restore'
        restore_snapshot(snapshot, target)
        relative = alias.relative_to(config.data_root)
        self.assertEqual((target/relative).read_bytes(), raw)
        original = json.loads(raw)
        self.assertEqual(original['original_address'], str(source))
        self.assertEqual(original['bindings']['helper']['ref'], str(h.HERE/'history.py'))
        # The old placement demonstrably falls outside this captured membership.
        self.assertFalse((target/'historical-custody/addresses'/alias.name).exists())

    def receipts(self):
        work = RUN/('status-'+uuid.uuid4().hex[:6]);work.mkdir()
        save(work/'plan.json', {'generated_object': {'artifact_id':'artifact:test'}})
        sha = status.digest(work/'plan.json')
        save(work/'inventory.json', {'plan_sha256':sha})
        save(work/'archive.json', {'plan_sha256':sha, 'inventory_sha256':status.digest(work/'inventory.json'), 'snapshot':'a'*64})
        save(work/'validation.json', {'plan_sha256':sha, 'inventory_sha256':status.digest(work/'inventory.json'), 'archive_sha256':status.digest(work/'archive.json'), 'snapshot':'a'*64, 'generated_object':{'role':'attestation','result':'pass','binding':{'artifact_id':'artifact:test','sha256':sha}}})
        return work

    def test_02_receipts_filter_completed_stages_without_hiding_failure(self):
        work = self.receipts()
        old = {'completed':['prepared'], 'remaining':list(status.STAGES[1:]), 'phase':'validated-original-preserved', 'native_progress':{'percent_done':.12}}
        view = status.derive(work, old)
        self.assertEqual(view['completed'], list(status.STAGES[:4]))
        self.assertEqual(view['remaining'], list(status.STAGES[4:]))
        self.assertNotIn('native_progress',view)
        self.assertEqual(view['last_native_progress'],old['native_progress'])
        failed = status.derive(work, {**old, 'phase':'failed', 'error':'current failed helper'})
        self.assertEqual((failed['phase'],failed['error']), ('failed','current failed helper'))
        false = json.loads((work/'validation.json').read_text()); false['archive_sha256']='0'*64
        save(work/'validation.json',false)
        with self.assertRaisesRegex(ValueError,'validation receipt differs'):status.derive(work,old)
        # A status-only inventory completion claim has no authority without its receipt.
        empty = RUN/'empty-status';empty.mkdir();save(empty/'plan.json',{})
        view = status.derive(empty, {'completed':['prepared','inventory'],'phase':'inventory'})
        self.assertIn('inventory',view['remaining'])

    def test_03_stream_final_summary_supersedes_sample_and_preserves_raw_evidence(self):
        work = RUN/'native-summary';work.mkdir();save(work/'plan.json',{})
        output = json.dumps({'message_type':'summary','total_files_processed':3,'total_bytes_processed':123,'snapshot_id':'a'*64})
        def native(*args, on_progress):
            on_progress({'percent_done':.12})
            return {'exit':0,'args':['backup']}, output
        with patch.object(h.native,'run_restic_backup',side_effect=native):
            h.call(work, {'repository':'synthetic-only','restic':{'ref':'not-executed'}}, ['backup','synthetic-only'], stream=True)
        state = json.loads((work/'status.json').read_text())
        self.assertIsNone(state['native_progress'])
        self.assertEqual(state['native_final']['state'],'complete')
        self.assertEqual(state['native_final']['summary']['total_files_processed'],3)
        self.assertEqual(next(work.glob('native-*.jsonl')).read_text(),output)
        self.assertEqual(status.final_native({'exit':7},output)['state'],'failed')

    def test_04_future_plan_classifies_payloads_before_work_begins(self):
        config = LatticeConfig(data_root=RUN/'plan-data', axisvi_root=None)
        store = LatticeStore(config)
        source = create_snapshot(config.data_root,reason='prospective-plan',source_revision='synthetic',schema_version=SCHEMA_VERSION,state_digest=None)
        repo = RUN/'plan-repository';repo.mkdir();(repo/'config').write_bytes(b'synthetic-only')
        work = RUN/'prospective-plan'
        plan = h.prepare(source,work,repo,Path(sys.executable))
        if ENTRY.parent.name == 'portable':
            self.assertIn(h.binding(ENTRY), plan['code'])
            self.assertEqual(plan['generated_object']['producer']['version'], '1.1.0')
        self.assertIn('disposable-at-creation',plan['verification_payloads']['classification'])
        self.assertFalse((work/'restore').exists())
        self.assertFalse(list(work.glob('decoded-*')))
        self.assertEqual(plan['verification_payloads']['raw']['path'],str(work/'restore'))
        self.assertEqual(h.prepare(source,work,repo,Path(sys.executable)),plan)

    def test_05_cli_intent_precedes_payloads_and_conflicting_retry_refuses(self):
        home=RUN/'payload-intent';home.mkdir();destination=home/'final';raw=home/'.final.historical-raw'
        plan=home/'plan.json';archive=home/'archive.json'
        storage=CODE/'storage/storage.py'
        save(plan,{'code':[{'ref':str(storage),'sha256':h.ev.sha256(storage)}]})
        save(archive,{'snapshot':'b'*64})
        value={'original_address':'/synthetic/backups/20260101T000000-a', 'bindings':{'plan':h.binding(plan),'archive':h.binding(archive)}}
        resolver.retain_payload_intent(value,destination,raw)
        marker=home/'.final.historical-payloads.json';original=marker.read_bytes()
        self.assertFalse(raw.exists());self.assertFalse(destination.exists())
        self.assertEqual(json.loads(original)['classification'],'disposable-at-creation')
        resolver.retain_payload_intent(value,destination,raw)
        self.assertEqual(marker.read_bytes(),original)
        bad=copy.deepcopy(value);bad['original_address']='/other/backups/address'
        with self.assertRaisesRegex(OSError,'payload intent differs'):resolver.retain_payload_intent(bad,destination,raw)

    def test_07_old_alias_home_and_stale_status_wrong_variants_rejected(self):
        address=RUN/'legacy-data/backups/20260101T000000-a'
        expected=address.parent.parent/'acceptance/historical-custody/addresses'
        self.assertEqual(resolver.alias_path(address.parent,address).parent,expected)
        code=(ROOT/'lattice/historical_custody.py').read_text()
        wrong=code.replace(".parent / 'acceptance' / 'historical-custody'", ".parent / 'historical-custody'")
        module=ModuleType('lattice.wrong_alias');module.__package__='lattice'
        with patch.dict(sys.modules, {module.__name__: module}):
            exec(compile(wrong,'old-alias-home-mutant','exec'),module.__dict__)
            with self.assertRaises(AssertionError):
                self.assertEqual(module.alias_path(address.parent,address).parent,expected)
        work=self.receipts();old={'completed':['prepared'],'remaining':list(status.STAGES[1:]),'phase':'archived','native_progress':{'percent_done':.12}}
        def requirement(view):
            self.assertNotIn('archive',view['remaining'])
            self.assertNotIn('native_progress',view)
        requirement(status.derive(work,old))
        with self.assertRaises(AssertionError):requirement(dict(old))

    def test_08_real_resolver_classifies_before_child_launch(self):
        home=RUN/'resolver-intent';home.mkdir();work=home/'work';work.mkdir()
        repository=home/'repository';repository.mkdir();backups=home/'data/backups'
        address=backups/'20260101T000000-a';destination=home/'output'
        storage=CODE/'storage/storage.py'
        save(work/'plan.json',{'repository':str(repository),'code':[h.binding(storage)]})
        save(work/'archive.json',{'snapshot':'c'*64})
        value={'original_address':str(address),'operation':str(work),'bindings':{'plan':h.binding(work/'plan.json'),'archive':h.binding(work/'archive.json'),'python':{'ref':sys.executable},'helper':{'ref':'not-executed'},'password_file':{'ref':'private-file-not-read'}}}
        raw=destination.with_name('.output.historical-raw')
        def child(*args,**kwargs):
            intent=json.loads((home/'.output.historical-payloads.json').read_text())
            self.assertEqual(intent['snapshot'],'c'*64)
            self.assertFalse(raw.exists());self.assertFalse(destination.exists())
            return SimpleNamespace(returncode=0,stdout=json.dumps({'original_address':str(address),'materialized_generation':str(raw/address.relative_to('/'))}))
        with patch.object(resolver,'read_alias',return_value=value),patch.object(resolver.subprocess,'run',side_effect=child):
            resolver.resolve(backups,address,destination)

    def test_09_terminal_transition_retains_last_raw_sample(self):
        work=RUN/'sample-history';work.mkdir();save(work/'plan.json',{})
        h.publish(work,phase='archive',native_progress={'percent_done':.12,'bytes_done':123})
        h.publish(work,native_progress=None,native_final={'state':'complete','exit':0})
        h.publish(work,phase='archived')
        state=json.loads((work/'status.json').read_text())
        self.assertEqual(state['last_native_progress'],{'percent_done':.12,'bytes_done':123})
        self.assertNotIn('native_progress',state)


if __name__=='__main__':
    RUN.mkdir(parents=True, exist_ok=True)
    print('RETAINED_RUN='+str(RUN),flush=True)
    result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Closure))
    save(RUN/'result.json',{'run':str(RUN),'run_count':result.testsRun,'success':result.wasSuccessful()})
    raise SystemExit(0 if result.wasSuccessful() else 1)
