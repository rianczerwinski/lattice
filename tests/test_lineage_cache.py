"""SQLite snapshot cache checks; no installed or OS closure authority."""
from contextlib import closing
import hashlib,json,sqlite3
import pytest
from lattice.installed_accounting import _LineageCache
from lattice.allocation_coverage import CoverageChanged


def planted(path,count=3,mode='delete'):
    records=[];tip=dict(attempt='a',count=0,head=None)
    with closing(sqlite3.connect(path)) as db:
        assert db.execute('PRAGMA journal_mode='+mode).fetchone()[0]==mode
        db.execute('CREATE TABLE state(k TEXT PRIMARY KEY,v TEXT)')
        db.execute('CREATE TABLE command_history(id TEXT PRIMARY KEY,attempt TEXT,record TEXT)')
        for i in range(count):
            identifier=f'c{i:04}'
            command=dict(registration_id=identifier,attempt_id='a',execution='e',baseline='b',home='/native/'+identifier)
            raw=json.dumps(dict(command=command,previous=tip),sort_keys=True,separators=(',',':'))
            records.append(raw)
            db.execute('INSERT INTO command_history VALUES(?,?,?)',(identifier,'a',raw))
            tip=dict(attempt='a',count=i+1,head=hashlib.sha256(raw.encode()).hexdigest())
        db.execute('INSERT INTO state VALUES(?,?)',('command-lineage:a',json.dumps(tip)))
        db.commit()
    return records


@pytest.mark.parametrize('mode',['delete','wal'])
def test_lineage_cache_detects_record_edit_without_changed_tip(tmp_path,mode):
    path=tmp_path/'ledger.sqlite3';records=planted(path,mode=mode)
    with closing(_LineageCache(lambda:None)) as cache:
        expected=cache.scopes(tmp_path,'a','e','b')
        assert len(expected)==3
        # Keep WAL writer open so the change is actually a WAL-frame commit,
        # rather than relying on a final-connection checkpoint to the DB file.
        with closing(sqlite3.connect(path)) as writer:
            tip=writer.execute("SELECT v FROM state WHERE k='command-lineage:a'").fetchone()
            writer.execute('UPDATE command_history SET record=? WHERE id=?',(records[0]+' ','c0000'));writer.commit()
            assert writer.execute("SELECT v FROM state WHERE k='command-lineage:a'").fetchone()==tip
            with pytest.raises(CoverageChanged,match='lineage'):
                cache.scopes(tmp_path,'a','e','b')
            writer.execute('UPDATE command_history SET record=? WHERE id=?',(records[0],'c0000'));writer.commit()
            assert cache.scopes(tmp_path,'a','e','b')==expected
        with pytest.raises(CoverageChanged,match='baseline'):
            cache.scopes(tmp_path,'a','e','different-original-baseline')
    assert cache.ledgers=={}


def test_lineage_cache_polls_between_pages_and_reuses_hashes(tmp_path,monkeypatch):
    from lattice import installed_accounting as installed
    path=tmp_path/'ledger.sqlite3';records=planted(path,257)
    hashes=[];polls=[];original=installed.digest
    def digest(value):
        hashes.append(value);return original(value)
    monkeypatch.setattr(installed,'digest',digest)
    with closing(_LineageCache(lambda:polls.append(len(hashes)))) as cache:
        result=cache.scopes(tmp_path,'a','e','b')
        assert len(result)==257 and len(hashes)==257
        assert max(b-a for a,b in zip(polls,polls[1:]))<=256, 'resource poll between record pages'
        assert polls.count(257)>=2, 'poll while traversing verified chain pages'
        before=len(hashes)
        assert cache.scopes(tmp_path,'a','e','b') is result
        assert len(hashes)==before
    (tmp_path/'poll-work.json').write_text(json.dumps(dict(hashes=len(hashes),polls=polls)))


def test_lineage_cache_replacement_cannot_reuse_old_inode(tmp_path):
    path=tmp_path/'ledger.sqlite3';planted(path)
    other=tmp_path/'replacement';other.mkdir();records=planted(other/'ledger.sqlite3')
    with closing(sqlite3.connect(other/'ledger.sqlite3')) as db:
        db.execute('UPDATE command_history SET record=? WHERE id=?',(records[0]+' ','c0000'));db.commit()
    with closing(_LineageCache(lambda:None)) as cache:
        cache.scopes(tmp_path,'a','e','b')
        path.rename(tmp_path/'retained-original.sqlite3')
        (other/'ledger.sqlite3').rename(path)
        with pytest.raises(CoverageChanged,match='lineage'):
            cache.scopes(tmp_path,'a','e','b')
