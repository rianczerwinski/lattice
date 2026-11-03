"""Installed-layout admission and exact fresh-process native resume."""
import importlib.metadata as metadata
import json
from pathlib import Path
import selectors
import shutil
import subprocess
import sys

import pytest

from lattice.snapshot_repository import atomic, document, sha
from test_repository_materialization import CHILD, compare, native


@pytest.fixture
def installed(tmp_path):
    """Wheel module layout, without source neighbors or an editable import path."""
    source = Path(__file__).resolve().parents[1]
    runtime = tmp_path/'runtime'
    site = runtime/'.venv/lib/python3.14/site-packages'
    site.mkdir(parents=True)
    shutil.copytree(source/'lattice',site/'lattice',ignore=shutil.ignore_patterns('__pycache__','*.pyc'))
    inventories = {}
    for dist in metadata.distributions():
        if dist.metadata['Name'] == 'lattice':
            continue
        direct = dist.read_text('direct_url.json')
        if direct and json.loads(direct).get('dir_info',{}).get('editable'):
            # Unrelated editable development tools are not installed-runtime dependencies.
            continue
        inventories[dist.metadata['Name']] = dist.version
        for item in dist.files:
            if '__pycache__' in item.parts or item.suffix == '.pyc':
                continue
            target = site/item
            assert target.resolve().is_relative_to(runtime)
            target.parent.mkdir(parents=True,exist_ok=True)
            shutil.copy2(dist.locate_file(item),target)
    app = site/'lattice-0.3.1.dist-info'
    app.mkdir()
    (app/'METADATA').write_text(metadata.distribution('lattice').read_text('METADATA'))
    (app/'WHEEL').write_text('Wheel-Version: 1.0\nGenerator: module-layout-fixture\nRoot-Is-Purelib: true\nTag: py3-none-any\n')
    members = sorted(p.relative_to(site).as_posix() for p in (site/'lattice').rglob('*') if p.is_file())
    (app/'RECORD').write_text(''.join(name+',,\n' for name in members+['lattice-0.3.1.dist-info/METADATA','lattice-0.3.1.dist-info/WHEEL','lattice-0.3.1.dist-info/RECORD']))
    assert not (site/'pyproject.toml').exists() and not (site/'uv.lock').exists()
    atomic(tmp_path/'installed-fixture.json',{'site':str(site),'dependencies':inventories,'source':str(source)})
    return site


def child(site,request,*,background=False):
    # -S excludes the development environment's editable .pth hooks and all
    # ambient site packages. Only the owned module-layout fixture is importable.
    script = 'import sys; sys.path.insert(0,sys.argv.pop(1));\n'+CHILD
    args = [sys.executable,'-B','-S','-c',script,str(site),str(request)]
    if background:
        return subprocess.Popen(args,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,cwd=site.parent)
    result = subprocess.run(args,capture_output=True,text=True,timeout=120,cwd=site.parent)
    atomic(request.with_suffix('.result.json'),{'returncode':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
    return result


def request_for(store,result,tmp_path,destination):
    return {'repository':str(store.repo.path),'kit':str(store.repo.kit),
        'control':str(tmp_path/'child-control'),'limits':vars(store.repo.limits),
        'snapshot':result['snapshot'],'destination':str(destination),
        'operation':str(destination.with_name('.'+destination.name+'.repository-restore')),
        'trace':str(tmp_path/'trace.jsonl')}


def test_installed_first_restore_without_source_neighbors(native,installed,tmp_path):
    store,result,truth,_ = native
    destination = tmp_path/'first'
    request = tmp_path/'first.json'
    atomic(request,request_for(store,result,tmp_path,destination))
    completed = child(installed,request)
    assert completed.returncode == 0,completed.stderr
    assert json.loads(completed.stdout)['restored']
    compare(destination,truth)
    assert document(tmp_path/'.first.repository-restore/status.json')['phase'] == 'complete'


def test_installed_killed_child_resume_and_changed_inputs(native,installed,tmp_path):
    store,result,truth,source = native
    destination = tmp_path/'restored'
    request = request_for(store,result,tmp_path,destination)
    home = Path(request['operation'])
    request['stop'] = True
    initial = tmp_path/'initial.json'
    atomic(initial,request)
    process = child(installed,initial,background=True)
    try:
        with selectors.DefaultSelector() as ready:
            ready.register(process.stdout,selectors.EVENT_READ)
            assert ready.select(timeout=90),'installed child did not reach durable unit'
        line = process.stdout.readline()
        assert line,process.stderr.read()
        assert json.loads(line) == {'completed':'a/first'}
        process.kill()
        stdout,stderr = process.communicate(timeout=10)
        atomic(tmp_path/'killed-child.json',{'returncode':process.returncode,'line':line,'stdout':stdout,'stderr':stderr})
        assert process.returncode < 0
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate(timeout=10)
    assert document(home/'status.json')['complete_units'] == 1
    retained = document(home/'request.json')
    first = home/'payload/a/first'
    inode = first.stat().st_ino
    source.rename(tmp_path/'source-unavailable')
    store.close()
    store.repo.control.rename(tmp_path/'catalog-unavailable')
    (tmp_path/'child-control').rename(tmp_path/'child-catalog-unavailable')
    request.update(stop=False,control=str(tmp_path/'fresh-control'),
        forbidden='o_'+sha(truth['a/first']),trace=str(tmp_path/'resume-trace.jsonl'))
    resume = tmp_path/'resume.json'
    atomic(resume,request)
    # Each independent mutation is performed on owned fixture bytes. RECORD
    # and version stay unchanged during code mutation: recorded hashes alone
    # cannot detect it. Keep the exact mutated bytes and process output.
    mutations = [('application',installed/'lattice/repository_backup.py'),
                 ('dependency',installed/'rfc8785/_impl.py'),
                 ('dependency-metadata',installed/'rfc8785-0.1.4.dist-info/METADATA')]
    for label,path in mutations:
        before = path.read_bytes()
        changed = before+b'\n# changed installed byte identity\n'
        path.write_bytes(changed)
        (tmp_path/(label+'-mutated.bin')).write_bytes(changed)
        refused = child(installed,resume)
        atomic(tmp_path/(label+'-refusal.json'),{'returncode':refused.returncode,'stderr':refused.stderr,'stdout':refused.stdout})
        assert refused.returncode != 0 and 'restore resume binding differs' in refused.stderr
        assert first.stat().st_ino == inode and first.read_bytes() == truth['a/first']
        assert document(home/'request.json') == retained and not destination.exists()
        path.write_bytes(before)
    # Missing inventory must fail closed, rather than producing an empty identity.
    record = installed/'rfc8785-0.1.4.dist-info/RECORD'
    held = record.with_name('RECORD-held')
    record.rename(held)
    refused = child(installed,resume)
    atomic(tmp_path/'missing-inventory-refusal.json',{'returncode':refused.returncode,'stderr':refused.stderr})
    assert refused.returncode != 0 and 'dependency inventory' in refused.stderr
    held.rename(record)
    completed = child(installed,resume)
    assert completed.returncode == 0,completed.stderr
    compare(destination,truth)
    assert (destination/'a/first').stat().st_ino == inode
    assert request['forbidden'] not in {json.loads(line)[1] for line in Path(request['trace']).read_text().splitlines()}
    assert document(home/'status.json')['remaining_units'] == 0
    atomic(tmp_path/'recovery-evidence.json',{'inode_before':inode,'inode_after':(destination/'a/first').stat().st_ino,
        'producer_binding':retained['binding']['producer_sha256'],'result':json.loads(completed.stdout),
        'truth':{name:sha(raw) for name,raw in truth.items()},'resume_trace':request['trace']})


def test_source_binding_retains_exact_manifests(tmp_path,monkeypatch):
    from lattice import repository_checkpoint as module
    package = tmp_path/'lattice'
    package.mkdir()
    producer = package/'repository_checkpoint.py'
    producer.write_bytes(b'# planted producer\n')
    project, lock = tmp_path/'pyproject.toml', tmp_path/'uv.lock'
    project.write_bytes(b'[project]\nname="fixture"\n')
    lock.write_bytes(b'version=1\n')
    monkeypatch.setattr(module,'__file__',str(producer))
    expected = {'lattice/repository_checkpoint.py':sha(producer.read_bytes()),
                'pyproject.toml':sha(project.read_bytes()),'uv.lock':sha(lock.read_bytes())}
    assert module.materialization_producer_binding() == expected
    lock.write_bytes(b'version=2\n')
    assert module.materialization_producer_binding() != expected
    lock.rename(tmp_path/'uv.lock-held')
    with pytest.raises(FileNotFoundError):
        module.materialization_producer_binding()


def test_installed_binding_refuses_unprovable_environments(installed,tmp_path):
    def probe(label):
        result = subprocess.run([sys.executable,'-B','-S','-c',
            'import sys,json; sys.path.insert(0,sys.argv[1]); '
            'from lattice.repository_checkpoint import materialization_producer_binding; '
            'print(json.dumps(materialization_producer_binding(),sort_keys=True))',str(installed)],
            capture_output=True,text=True,timeout=30,cwd=installed.parent)
        atomic(tmp_path/(label+'.json'),{'returncode':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result
    original = probe('original')
    assert original.returncode == 0,original.stderr
    # Interpreter caches are permitted; application resources change identity.
    caches = installed/'lattice/__pycache__'
    caches.mkdir(exist_ok=True)
    (caches/'ignored.pyc').write_bytes(b'cache')
    assert probe('cache').stdout == original.stdout
    (installed/'lattice/planted-resource.txt').write_bytes(b'changed resource')
    changed = probe('resource')
    assert changed.returncode == 0 and changed.stdout != original.stdout
    app = installed/'lattice-0.3.1.dist-info'
    direct = app/'direct_url.json'
    direct.write_text('{"url":"file:///synthetic","dir_info":{"editable":true}}')
    refused = probe('editable')
    assert refused.returncode != 0 and 'editable materializer dependency' in refused.stderr
    direct.rename(tmp_path/'editable-direct-url-held.json')
    shutil.copytree(installed/'rfc8785-0.1.4.dist-info',installed/'duplicate-0.1.dist-info')
    refused = probe('ambiguous')
    assert refused.returncode != 0 and 'ambiguous materializer dependency' in refused.stderr
