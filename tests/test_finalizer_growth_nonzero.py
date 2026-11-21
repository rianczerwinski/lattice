"""Small independently planted union oracles for nonzero bases and arena overlap."""
from lattice.file_birth import fstat as allocation_fstat

from contextlib import closing
import json
import os
import sqlite3

import pytest

from lattice.backup_allocation import birth
from lattice.backup_attribution import DOMAINS
from lattice.finalization_tail import Tail
from lattice.native_settlement import canonical


@pytest.mark.parametrize('arena_case',['absent','partial','historical-larger'])
def test_finalizer_union_preserves_nonzero_bases_and_arena_overlap(tmp_path,arena_case):
    job,aid='a'*32,'b'*32
    home=tmp_path/'jobs'/job;attempt=home/'attempts'/aid;attempt.mkdir(parents=True)
    (home/'request.json').write_bytes(canonical(dict(job_id=job,limits=dict(max_volume_growth_bytes=1024**3))))
    ledger_home=tmp_path/'ledger';ledger_home.mkdir();path=ledger_home/'ledger.sqlite3'
    tail=Tail(home,aid)
    try:
        arena=tail.body['arena_charge']
        # Historical growth may exceed the arena's current named allocation.
        arena_delta={'absent':0,'partial':arena//2,'historical-larger':arena+512}[arena_case]
        key=lambda dev,ino,born:json.dumps([dev,ino,born],separators=(',',':'))
        overlap,covered,shrunk,extra=[key(99,i,'planted') for i in range(4)]
        tail.body['members']={
            overlap:dict(domain='control',base=4096,amount=9000),
            covered:dict(domain='control',base=500,amount=1500),
            shrunk:dict(domain='control',base=200,amount=100),
            extra:dict(domain='control',base=500,amount=2000),
        }
        rows=[('control',99,0,'planted',4096),('control',99,1,'planted',2000),
              ('native-repository',99,9,'payload',8192)]
        if arena_delta:
            rows.append(('control',*tail.body['arena_identity'],birth(allocation_fstat(tail.fd)),arena_delta))
        with closing(sqlite3.connect(path)) as db:
            db.executescript('CREATE TABLE state(k TEXT PRIMARY KEY,v TEXT); CREATE TABLE totals(domain TEXT PRIMARY KEY,base INTEGER,growth INTEGER); CREATE TABLE growth(domain TEXT,dev INTEGER,ino INTEGER,birth TEXT,amount INTEGER,PRIMARY KEY(dev,ino,birth));')
            db.executemany('INSERT INTO state VALUES(?,?)',[
                ('phase','sealed'),('baseline','f'*64),('config',json.dumps(dict(execution='capture-'+job))),('control_highwater','555')])
            db.executemany('INSERT INTO growth VALUES(?,?,?,?,?)',rows)
            db.executemany('INSERT INTO totals VALUES(?,?,?)',[
                (domain,12345,sum(row[4] for row in rows if row[0]==domain)) for domain in DOMAINS])
            db.commit()
        # Independent inode union: max(4096,9000-4096)=4904;
        # max(2000,1500-500)=2000; shrink contributes zero; extra=1500;
        # payload=8192; arena=max(current,historical). Baseline is no credit.
        expected=4904+2000+0+1500+8192+max(arena,arena_delta)
        assert tail.ingest_ledger(ledger_home)
        assert len(tail.body['members'])==4
        assert tail.total()==expected, 'nonzero-base/arena inode union differs'
        assert tail.body['ledger_control_floor']==555
        with closing(sqlite3.connect(path)) as db:
            db.execute("UPDATE state SET v='444' WHERE k='control_highwater'");db.commit()
        assert tail.ingest_ledger(ledger_home)
        assert tail.total()==expected, 'repeated ingestion changed nonzero-base/arena union'
        assert tail.body['ledger_control_floor']==555
        with closing(sqlite3.connect(path)) as db:
            # The independent total includes this row in both readings.
            assert db.execute("SELECT base FROM totals WHERE domain='control'").fetchone()==(12345,)
            db.execute("UPDATE totals SET growth=growth-1 WHERE domain='control'");db.commit()
        with pytest.raises(OSError,match='growth decreased'):
            tail.ingest_ledger(ledger_home)
        assert tail.total()==expected
    finally:
        tail.close()
