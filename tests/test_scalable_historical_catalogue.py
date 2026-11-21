"""Independent planted byte authority for the new disk-backed inventory phase."""
import gzip
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest

from ops.historical_custody.scalable.code import catalogue as c


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fixture(tmp_path, count=9):
    source = tmp_path/'backups'/'20261121T010000-abc'
    (source/'blobs').mkdir(parents=True)
    (source/'empty').mkdir()
    database = tmp_path/'original.sqlite'
    with sqlite3.connect(database) as db:
        db.execute('CREATE TABLE original(value TEXT)')
        db.execute("INSERT INTO original VALUES('retained independent truth')")
    raw = database.read_bytes()
    (source/'lattice.sqlite3.gz').write_bytes(gzip.compress(raw, mtime=0))
    for i in range(count-1):
        path = source/'blobs'/f'file-{i:06}'
        path.write_bytes(f'original {i}\n'.encode())
        path.chmod(0o640 if i%2 else 0o600)
    rows = [{'path':p.relative_to(source).as_posix(), 'byte_count':p.stat().st_size,
             'sha256':sha(p), 'mode':p.stat().st_mode&0o7777}
            for p in sorted(source.rglob('*')) if p.is_file()]
    header = {'contract_version':'LatticeBackup/4.0',
              'database':{'path':'lattice.sqlite3.gz','encoding':'gzip',
                          'byte_count':len(raw),'sha256':hashlib.sha256(raw).hexdigest()}}
    write_inventory(source, header, rows)
    return source, rows


def write_inventory(source, header, rows):
    raw = b''.join(json.dumps(row, sort_keys=True).encode()+b'\n' for row in rows)
    (source/'inventory.jsonl').write_bytes(raw)
    header['inventory'] = {'path':'inventory.jsonl','encoding':'canonical-jsonl-v1',
                           'byte_count':len(raw),'item_count':len(rows),
                           'sha256':hashlib.sha256(raw).hexdigest()}
    (source/'snapshot.json').write_text(json.dumps(header, sort_keys=True))


@pytest.mark.oracle
def test_catalogue_preserves_exact_files_modes_empty_directories_and_source(tmp_path):
    source, rows = fixture(tmp_path)
    original = {p.relative_to(source).as_posix():(sha(p),p.stat().st_mode&0o7777)
                for p in source.rglob('*') if p.is_file()}
    with c.Catalogue(tmp_path/'catalogue',source,'a'*64) as index:
        result = index.scan()
        actual = {p:(size,digest,mode) for p,size,digest,mode in index.db.execute('SELECT path,bytes,sha256,mode FROM observed WHERE kind=\'file\'')}
        assert actual == {p:( (source/p).stat().st_size, digest,mode) for p,(digest,mode) in original.items()}
        assert index.db.execute("SELECT kind FROM observed WHERE path='empty'").fetchone() == ('directory',)
        assert result['committed_files'] == len(rows)+2
        assert result['committed_bytes'] == sum((source/p).stat().st_size for p in original)
        assert index.get('complete') is True
    assert {p.relative_to(source).as_posix():(sha(p),p.stat().st_mode&0o7777)
            for p in source.rglob('*') if p.is_file()} == original
    with c.Catalogue(tmp_path/'catalogue',source,'a'*64) as index:
        assert index.scan() == result


@pytest.mark.regression
def test_interrupted_proofs_reuse_completed_payloads_in_a_new_operator(tmp_path,monkeypatch):
    source,_ = fixture(tmp_path)
    monkeypatch.setattr(c,'CHECKPOINT_FILES',3)
    def stop(update):
        if update['phase']=='inventory' and update['committed_files']>=5:
            raise InterruptedError('planted durable boundary')
    with pytest.raises(InterruptedError):
        with c.Catalogue(tmp_path/'catalogue',source,'a'*64) as index:
            index.scan(on_checkpoint=stop)
    with sqlite3.connect(tmp_path/'catalogue/index.sqlite') as db:
        complete = {r[0] for r in db.execute("SELECT path FROM observed WHERE kind='file' AND path LIKE 'blobs/%'")}
    assert complete
    original_digest, hashed = c.digest, []
    def observe(path):
        if Path(path).parent == source/'blobs':
            hashed.append(Path(path).relative_to(source).as_posix())
        return original_digest(path)
    monkeypatch.setattr(c,'digest',observe)
    with c.Catalogue(tmp_path/'catalogue',source,'a'*64) as replacement:
        assert replacement.scan()['committed_files']==11
        assert not complete.intersection(hashed), 'completed payload hashing was repeated'


@pytest.mark.regression
def test_declaration_cursor_survives_interruption(tmp_path,monkeypatch):
    source,_ = fixture(tmp_path)
    monkeypatch.setattr(c,'CHECKPOINT_FILES',3)
    def stop(update):
        if update['phase']=='declarations':
            raise InterruptedError('declaration checkpoint')
    with pytest.raises(InterruptedError):
        with c.Catalogue(tmp_path/'catalogue',source,'a'*64) as index:
            index.import_declarations(on_checkpoint=stop)
    with c.Catalogue(tmp_path/'catalogue',source,'a'*64) as index:
        assert index.get('declared_count')==3
        index.scan()
        assert index.db.execute('SELECT count(*) FROM declaration').fetchone()==(11,)


@pytest.mark.contract
@pytest.mark.parametrize('fault',['missing','substituted','extra','duplicate','omitted-declaration','mode','symlink'])
def test_false_membership_cannot_complete(tmp_path,fault):
    source,rows = fixture(tmp_path)
    target = source/'blobs/file-000000'
    if fault=='missing':
        target.rename(tmp_path/'held-original')
    elif fault=='substituted':
        target.write_bytes(b'wrong bytes')
    elif fault=='extra':
        (source/'extra').write_bytes(b'undeclared')
    elif fault=='mode':
        target.chmod(0o444)
    elif fault=='symlink':
        (source/'redirect').symlink_to(tmp_path/'original.sqlite')
    else:
        header = json.loads((source/'snapshot.json').read_bytes())
        selected = rows+[rows[0]] if fault=='duplicate' else [r for r in rows if r['path']!='blobs/file-000000']
        write_inventory(source,header,selected)
    with pytest.raises(ValueError):
        with c.Catalogue(tmp_path/'catalogue',source,'a'*64) as index:
            index.scan()
    with sqlite3.connect(tmp_path/'catalogue/index.sqlite') as db:
        assert db.execute("SELECT value FROM meta WHERE key='complete'").fetchone() is None


@pytest.mark.contract
def test_changed_plan_and_completed_source_refuse_reuse(tmp_path):
    source,_=fixture(tmp_path)
    with c.Catalogue(tmp_path/'catalogue',source,'a'*64) as index:
        index.scan()
    original=sha(tmp_path/'catalogue/index.sqlite')
    with pytest.raises(ValueError,match='ownership differs'):
        c.Catalogue(tmp_path/'catalogue',source,'b'*64)
    assert sha(tmp_path/'catalogue/index.sqlite')==original
    (source/'blobs/file-000000').write_bytes(b'changed after completion')
    with pytest.raises(ValueError,match='changed since checkpoint'):
        with c.Catalogue(tmp_path/'catalogue',source,'a'*64) as index:
            index.scan()


@pytest.mark.contract
def test_sqlite_byte_ceiling_refuses_without_false_completion(tmp_path):
    source,_=fixture(tmp_path,257)
    original=sha(source/'inventory.jsonl')
    with pytest.raises(sqlite3.OperationalError,match='full'):
        with c.Catalogue(tmp_path/'catalogue',source,'a'*64,max_database_bytes=65536) as index:
            index.scan()
    assert (tmp_path/'catalogue/index.sqlite').stat().st_size<=65536
    with sqlite3.connect(tmp_path/'catalogue/index.sqlite') as db:
        assert db.execute("SELECT value FROM meta WHERE key='complete'").fetchone() is None
    assert sha(source/'inventory.jsonl')==original


@pytest.mark.contract
@pytest.mark.parametrize('address',['../outside','/outside','a//b','.', 'a\x00b'])
def test_unsafe_relative_addresses_refused(address):
    with pytest.raises(ValueError):
        c.relative(address)


@pytest.mark.contract
def test_manifest_fifo_refuses_before_read(tmp_path):
    source,_=fixture(tmp_path)
    (source/'snapshot.json').rename(tmp_path/'original-manifest')
    os.mkfifo(source/'snapshot.json')
    with pytest.raises(ValueError,match='regular file'):
        c.header(source)


@pytest.mark.regression
def test_false_complete_flag_cannot_replace_proof(tmp_path):
    source,_=fixture(tmp_path)
    with c.Catalogue(tmp_path/'catalogue',source,'a'*64) as index:
        index.import_declarations()
        index.put('complete',True)
        index.db.commit()
    with pytest.raises(ValueError,match='missing or mismatched'):
        with c.Catalogue(tmp_path/'catalogue',source,'a'*64) as replacement:
            replacement.scan()


@pytest.mark.regression
def test_process_death_preserves_completed_file_proofs(tmp_path,monkeypatch):
    source,_=fixture(tmp_path)
    script = """
import os,sys
from pathlib import Path
from ops.historical_custody.scalable.code import catalogue as c
source,home=map(Path,sys.argv[1:])
c.CHECKPOINT_FILES=3
original=c.digest
count=0
def stop(path):
    global count
    if Path(path).parent==source/'blobs':
        count+=1
        if count==3: os._exit(37)
    return original(path)
c.digest=stop
with c.Catalogue(home,source,'a'*64) as index:
    index.scan()
"""
    result=subprocess.run([sys.executable,'-B','-c',script,str(source),str(tmp_path/'catalogue')],
                          capture_output=True,text=True,timeout=20)
    assert result.returncode==37,result.stderr
    with sqlite3.connect(tmp_path/'catalogue/index.sqlite') as db:
        completed={r[0] for r in db.execute("SELECT path FROM observed WHERE kind='file' AND path LIKE 'blobs/%'")}
    assert completed, 'process death erased completed payload work'
    original,hashed=c.digest,set()
    def observe(path):
        if Path(path).parent==source/'blobs':
            hashed.add(Path(path).relative_to(source).as_posix())
        return original(path)
    monkeypatch.setattr(c,'digest',observe)
    with c.Catalogue(tmp_path/'catalogue',source,'a'*64) as replacement:
        assert replacement.scan()['committed_files']==11
    assert not completed.intersection(hashed)


# Independent source authority: the already-admitted portable generation.
PORTABLE_DIGESTS = {'ops/historical_custody/portable/code/custody/custody.py': '20649e282184010b64e0fa56346b7afc247805c1da890d7128817c1f9aad6630', 'ops/historical_custody/portable/code/custody/receipt_store.py': '6bdf1ae0e0654f45774303554847a80f77b94243f686292afecf846f50e0d320', 'ops/historical_custody/portable/code/custody/snapshot_evidence.py': '222e9058e81df0f13611a8e701896dd4549f3be0f3c9d6efeb2866e78dbf7de3', 'ops/historical_custody/portable/code/custody/staging_archive.py': '89c156f7e520f785a7a1e96c25c7e256a32d49145e0f98dbf7babbb9a97a2b03', 'ops/historical_custody/portable/code/history.py': 'ad1ac4e3610a1c849c262b4cf653b345fc90b49794a63ab149f95812be03a1d5', 'ops/historical_custody/portable/code/history_status.py': '9655354966d77c91a1e2010ad3fcfc5502931108fb4ac90aed5392e6d2be93aa', 'ops/historical_custody/portable/code/initialization.py': '1c1c3ca09344b039ba422ada72e88b2b2de317182a153a113852c7787f18e69c', 'ops/historical_custody/portable/code/initialize_repository.py': 'de77dabc0d429071240c0b62ff53f036effafbca9509f119e9b4aae63143b52e', 'ops/historical_custody/portable/code/storage/storage.py': 'c7bc3e54dfdb95dae35022a467fa737c7c70602f333fab9b479b530fd73b4594', 'ops/historical_custody/portable/code/verify_history.py': 'fad613f3b86c9144d8cba1d8a7d5422eed609e1224c4619aee4b3ea758809daf', 'ops/historical_custody/portable/register.py': '9e5c521e23846a1d60d1878113d415a9b1241a28e997aa3ddaaed505908a0473'}

@pytest.mark.contract
def test_admitted_portable_generation_is_unchanged():
    root=Path(__file__).resolve().parents[1]
    for name,expected in PORTABLE_DIGESTS.items():
        assert sha(root/name)==expected, name


@pytest.mark.contract
def test_oversized_payload_refuses_before_hash_read(tmp_path,monkeypatch):
    source,_=fixture(tmp_path)
    target=source/'blobs/file-000000'
    with target.open('ab') as stream:stream.truncate(2*1024**2)
    original=c.digest
    def no_read(path):
        if Path(path)==target:raise AssertionError('oversized payload was read')
        return original(path)
    monkeypatch.setattr(c,'digest',no_read)
    with pytest.raises(ValueError,match='size/mode'):
        with c.Catalogue(tmp_path/'catalogue',source,'a'*64) as index:index.scan()


@pytest.mark.contract
def test_bound_dependency_can_be_hardlinked_without_weakening_payload_policy(tmp_path):
    source=tmp_path/'binary';source.write_bytes(b'known dependency bytes')
    import os
    os.link(source,tmp_path/'other-name')
    with pytest.raises(ValueError,match='unaliased'):c.digest(source)
    assert c.digest(source,unaliased=False)==sha(source)
