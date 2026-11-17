"""Repository-scoped inventory generations in the existing coverage SQLite DB.

Only one unpublished successor exists. Bounded preparation may end predecessor
intervals at that successor: pinned readers still see their old intervals until
the pointer commits. Never skip a failed successor number. A changed coverage
revision requires bounded rollback before that successor can be prepared again.
This is cooperative writer coverage, not detection of arbitrary same-user edits.
"""
import hashlib
import json
import time
from pathlib import Path

from .allocation_coverage import CoverageChanged
from .backup_attribution import DOMAINS

PAGE = 256


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'))


def digest(value):
    return hashlib.sha256(encoded(value).encode()).hexdigest()


class Inventory:
    """No file walk, history copy, whole-table hash or COUNT at ordinary entry."""
    def __init__(self, coverage, binding, *, overhead, excluded=()):
        self.coverage, self.db, self.binding = coverage, coverage.db, encoded(binding)
        self.excluded = tuple(map(Path, excluded))
        # The caller must account the finite SQLite family before this schema
        # migration as well as after commits/close. No recursive self-inventory.
        if not callable(overhead):
            raise CoverageChanged('shared inventory pre-open overhead observation missing')
        self.overhead = overhead
        overhead()
        with coverage._transaction():
            self.db.execute('CREATE TABLE IF NOT EXISTS inv_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL)')
            self.db.execute('''CREATE TABLE IF NOT EXISTS inv_generations(
                id INTEGER PRIMARY KEY,parent INTEGER NOT NULL,binding TEXT NOT NULL,
                captured TEXT NOT NULL,phase TEXT NOT NULL,cursor TEXT NOT NULL,
                chain TEXT NOT NULL,totals TEXT NOT NULL)''')
            self.db.execute('''CREATE TABLE IF NOT EXISTS inv_members(
                path TEXT NOT NULL,start INTEGER NOT NULL,until INTEGER,
                domain TEXT NOT NULL,dev INTEGER NOT NULL,ino INTEGER NOT NULL,
                birth TEXT NOT NULL,amount INTEGER NOT NULL,kind TEXT NOT NULL,
                sig TEXT NOT NULL,recurring INTEGER NOT NULL,mutable INTEGER NOT NULL,
                PRIMARY KEY(path,start))''')
            self.db.execute('''CREATE TABLE IF NOT EXISTS inv_pages(
                generation INTEGER NOT NULL,key TEXT NOT NULL,sha TEXT NOT NULL,
                result TEXT NOT NULL,PRIMARY KEY(generation,key))''')
            self.db.execute('CREATE TABLE IF NOT EXISTS inv_registrations(generation INTEGER NOT NULL,token TEXT NOT NULL,owner TEXT NOT NULL,revision INTEGER NOT NULL,PRIMARY KEY(generation,token))')
            self.db.execute('CREATE INDEX IF NOT EXISTS inv_member_end ON inv_members(until,path)')
            self.db.execute('CREATE INDEX IF NOT EXISTS inv_member_start ON inv_members(start,path)')
            self.db.execute('CREATE INDEX IF NOT EXISTS inv_current_mutables ON inv_members(path) WHERE mutable=1 AND until IS NULL')
            self.db.execute('CREATE INDEX IF NOT EXISTS inv_current_fences ON inv_members(path) WHERE recurring=1 AND until IS NULL')
            self.db.execute('''CREATE TABLE IF NOT EXISTS inv_inodes(
                dev INTEGER NOT NULL,ino INTEGER NOT NULL,birth TEXT NOT NULL,
                start INTEGER NOT NULL,until INTEGER,domain TEXT NOT NULL,
                refs INTEGER NOT NULL,amount INTEGER NOT NULL,
                PRIMARY KEY(dev,ino,birth,start))''')
            self.db.execute('CREATE INDEX IF NOT EXISTS inv_inode_end ON inv_inodes(until,dev,ino,birth)')
            self.db.execute('CREATE INDEX IF NOT EXISTS inv_inode_start ON inv_inodes(start,dev,ino,birth)')
            if self._get('schema') not in (None, '1'):
                raise CoverageChanged('shared inventory schema unsupported')
            if self._get('schema') is None:
                self._put('schema', '1'); self._put('published', '0')
        overhead()

    def _get(self, key):
        row = self.db.execute('SELECT v FROM inv_meta WHERE k=?', (key,)).fetchone()
        return row[0] if row else None

    def _put(self, key, value):
        self.db.execute('INSERT OR REPLACE INTO inv_meta VALUES(?,?)', (key, str(value)))

    @property
    def published(self):
        return int(self._get('published'))

    def member(self, generation, path):
        return self.db.execute('''SELECT domain,dev,ino,birth,amount,kind,sig,recurring,mutable
            FROM inv_members WHERE path=? AND start<=? AND (until IS NULL OR until>?)
            ORDER BY start DESC LIMIT 1''', (str(path), generation, generation)).fetchone()

    def inode(self, generation, identity):
        row = self.db.execute('''SELECT domain,amount,refs FROM inv_inodes
            WHERE dev=? AND ino=? AND birth=? AND start<=? AND (until IS NULL OR until>?)
            ORDER BY start DESC LIMIT 1''', (*identity, generation, generation)).fetchone()
        return row[:2] if row and row[2] else None

    def generation(self, number):
        row = self.db.execute('SELECT binding,phase,chain,totals FROM inv_generations WHERE id=?',
                              (number,)).fetchone()
        if row is None or row[0] != self.binding or row[1] != 'published':
            raise CoverageChanged('pinned generation absent, unpublished or incompatible')
        return dict(chain=row[2], totals=json.loads(row[3]))

    def fences(self, number, *, after=''):
        # The partial indexes are a work bound: inv_member_end also contains
        # every closed current member and SQLite otherwise prefers that index.
        # Require each live-only index without relying on ANALYZE/statistics.
        # The merge holds at most two bounded pages.
        if number!=self.published:
            raise CoverageChanged('entry fences require the current published generation')
        result={}
        for predicate,index in (('recurring=1','inv_current_fences'),
                                ('mutable=1','inv_current_mutables')):
            rows=self.db.execute(f"""SELECT path,domain,dev,ino,birth,amount,kind,sig,mutable
                FROM inv_members INDEXED BY {index} WHERE {predicate} AND until IS NULL AND path>? AND start<=? ORDER BY path LIMIT ?""",
                (after,number,PAGE)).fetchall()
            result.update((row[0],row) for row in rows)
        return [result[path] for path in sorted(result)[:PAGE]]

    def _check(self, raw):
        expected = json.loads(raw)
        if (expected['epoch'] != self.coverage._get('epoch') or
                expected['revision'] != int(self.coverage._get('revision'))):
            raise CoverageChanged('inventory measurement revision/overlap changed')
        barriers = self.db.execute('SELECT key,scope,reason,revision FROM wc_barriers ORDER BY key LIMIT 257').fetchall()
        if len(barriers)>256 or digest(barriers) != self._get('preparing-barriers'):
            raise CoverageChanged('legacy boundary changed during inventory preparation')
        return expected

    def capture_step(self, number):
        """Persist one <=256-token page. No closure is inferred or settled."""
        with self.coverage._transaction():
            row=self.db.execute('SELECT captured,phase FROM inv_generations WHERE id=?',(number,)).fetchone()
            expected=self._check(row[0])
            if row[1]!='capture':
                return True
            cursor=self._get('capture:'+str(number)) or ''
            rows=self.db.execute("SELECT token,owner,revision,state,scopes FROM wc_writers INDEXED BY wc_dirty_tokens WHERE state!='settled' AND token>? ORDER BY token LIMIT ?",(cursor,PAGE)).fetchall()
            for token,owner,revision,state,raw in rows:
                self.coverage.check()
                paths=tuple(map(Path,json.loads(raw)))
                relevant=[p for p in paths if any(p.is_relative_to(s) or Path(s).is_relative_to(p) for s in expected['scopes'])]
                if not relevant:
                    continue
                omitted=[any(p.is_relative_to(e) for e in self.excluded) for p in paths]
                if all(omitted):
                    continue
                if any(omitted) or state!='closed' or len(relevant)!=len(paths):
                    raise CoverageChanged('unclosed/partially measured writer overlaps reusable inventory')
                self.db.execute('INSERT INTO inv_registrations VALUES(?,?,?,?)',(number,token,owner,revision))
            if rows:
                self._put('capture:'+str(number),rows[-1][0])
            else:
                self.db.execute("UPDATE inv_generations SET phase='preparing' WHERE id=?",(number,))
        self.overhead()
        return not rows

    def begin(self, scopes, *, barrier_authority, expected_coverage=None):
        """Resume exact registration pages before allowing inventory export.

        Global coverage revision binds all pages. External change invalidates
        the candidate; a retry never skips tokens inserted behind its cursor.
        """
        with self.coverage._transaction():
            if expected_coverage is not None and expected_coverage!=[self.coverage._get('epoch'),int(self.coverage._get('revision'))]:
                raise CoverageChanged('adoption coverage changed before capture')
            parent=self.published;number=parent+1
            found=self.db.execute('SELECT binding,captured,phase FROM inv_generations WHERE id=?',(number,)).fetchone()
            if found is not None:
                if found[0]!=self.binding or found[2]=='reset':
                    raise CoverageChanged('unfinished inventory incompatible; bounded reset required')
                self._check(found[1])
            else:
                barriers=self.db.execute('SELECT key,scope,reason,revision FROM wc_barriers ORDER BY key LIMIT 257').fetchall()
                if len(barriers)>256 or barrier_authority(barriers) is not True:
                    raise CoverageChanged('unmediated legacy writer prevents inventory reuse')
                captured=dict(epoch=self.coverage._get('epoch'),revision=int(self.coverage._get('revision')),
                    scopes=self.coverage._scopes(scopes),registrations=[],paged=True)
                totals=self.generation(parent)['totals'] if parent else {d:0 for d in DOMAINS}
                chain=self.generation(parent)['chain'] if parent else digest(self.binding)
                self._put('preparing-barriers',digest(barriers))
                self.db.execute('INSERT INTO inv_generations VALUES(?,?,?,?,?,?,?,?)',
                    (number,parent,self.binding,encoded(captured),'capture','',chain,encoded(totals)))
        self.overhead()
        while not self.capture_step(number):
            self.coverage.check()
        return number

    def _inode_delta(self, number, identity, domain, refs, amount, totals):
        row = self.db.execute('''SELECT domain,refs,amount,start FROM inv_inodes
            WHERE dev=? AND ino=? AND birth=? AND start<=? AND (until IS NULL OR until>?)
            ORDER BY start DESC LIMIT 1''', (*identity,number,number)).fetchone()
        old_domain, old_refs, old_amount = row[:3] if row else (domain,0,0)
        new_refs = old_refs+refs
        if new_refs < 0:
            raise CoverageChanged('inventory alias reference underflow')
        new_amount = old_amount if amount is None else amount
        totals[old_domain] -= old_amount if old_refs else 0
        totals[old_domain] += new_amount if new_refs else 0
        if row and row[3] != number:
            self.db.execute('UPDATE inv_inodes SET until=? WHERE dev=? AND ino=? AND birth=? AND start=?',
                            (number,*identity,row[3]))
        self.db.execute('INSERT OR REPLACE INTO inv_inodes VALUES(?,?,?,?,NULL,?,?,?)',
                        (*identity,number,old_domain,new_refs,new_amount))

    def page(self, number, records, *, cursor, key):
        """Accept <=256 independently measured records or explicit absences.

        Each record is (path, member-or-None), where member matches member().
        Namespace discovery and lifecycle authority belong to the entry adapter.
        Idempotency binds the exact prior cursor; callers persist ordered pages.
        """
        records = tuple((str(path),member) for path,member in records)
        if not records or len(records)>PAGE or len({str(p) for p,_ in records}) != len(records):
            raise ValueError('bounded nonempty unique inventory page required')
        page_sha=digest([cursor,records])
        with self.coverage._transaction():
            current=self.db.execute('SELECT captured,phase FROM inv_generations WHERE id=?',(number,)).fetchone()
            if current is None or current[1]!='preparing' or number!=self.published+1:
                raise CoverageChanged('inventory successor is not preparing')
            self._check(current[0])
            prior=self.db.execute('SELECT sha,result FROM inv_pages WHERE generation=? AND key=?',(number,key)).fetchone()
            if prior is not None:
                if prior[0]!=page_sha:
                    raise CoverageChanged('inventory page replay differs')
                return prior[1]
            row = self.db.execute('SELECT captured,phase,cursor,chain,totals FROM inv_generations WHERE id=?', (number,)).fetchone()
            if row is None or number != self.published+1 or row[1]!='preparing':
                raise CoverageChanged('inventory successor is not preparing')
            self._check(row[0])
            if cursor != row[2]:
                raise CoverageChanged('inventory page cursor changed')
            totals=json.loads(row[4]); chain=row[3]
            for path,member in records:
                path=str(self.coverage._scopes((path,))[0])
                old=self.member(number,path)
                if old:
                    self._inode_delta(number,old[1:4],old[0],-1,None,totals)
                self.db.execute('UPDATE inv_members SET until=? WHERE path=? AND start<? AND until IS NULL',
                                (number,path,number))
                # Replaying a replacement within this candidate replaces only
                # its own row; no old pinned generation is rewritten.
                self.db.execute('DELETE FROM inv_members WHERE path=? AND start=?',(path,number))
                if member is not None:
                    domain,dev,ino,born,amount,kind,sig,recurring,mutable=member
                    if domain not in DOMAINS or type(amount) is not int or amount<0 or kind not in ('file','directory'):
                        raise ValueError('invalid independently measured member')
                    self.db.execute('INSERT INTO inv_members VALUES(?,?,NULL,?,?,?,?,?,?,?,?,?)',
                        (path,number,domain,dev,ino,born,amount,kind,sig,int(recurring),int(mutable)))
                    self._inode_delta(number,(dev,ino,born),domain,1,amount,totals)
                chain=hashlib.sha256(bytes.fromhex(chain)+encoded([path,member]).encode()).hexdigest()
            next_cursor=key
            self.db.execute('INSERT INTO inv_pages VALUES(?,?,?,?)',(number,key,page_sha,next_cursor))
            self.db.execute('UPDATE inv_generations SET cursor=?,chain=?,totals=? WHERE id=?',
                            (str(next_cursor),chain,encoded(totals),number))
        self.overhead()
        return str(next_cursor)

    def publish(self, number, *, complete):
        """Pointer, totals and only captured dirty revisions commit together."""
        with self.coverage._transaction():
            row=self.db.execute('SELECT captured,phase FROM inv_generations WHERE id=?',(number,)).fetchone()
            if not complete or row is None or row[1]!='preparing' or number!=self.published+1:
                raise CoverageChanged('independent complete reconciliation required')
            captured=self._check(row[0])
            revision=self.coverage._bump()
            cursor=''; consumed=0; began=time.monotonic()
            # Final pointer and dirty settlement remain ONE transaction. Page
            # reads bound memory; resource/freshness refusal rolls it all back.
            # Only the current dirty delta participates, never settled history.
            legacy=captured.get('registrations',[]) if not captured.get('paged') else None
            while True:
                if legacy is not None:
                    rows=[(r['token'],r['owner'],r['revision']) for r in legacy]
                    legacy=[]
                else:
                    rows=self.db.execute('SELECT token,owner,revision FROM inv_registrations WHERE generation=? AND token>? ORDER BY token LIMIT ?',
                        (number,cursor,PAGE)).fetchall()
                if not rows:
                    break
                for token,owner,expected_revision in rows:
                    self.coverage.check()
                    if time.monotonic()-began>=6.0:
                        raise CoverageChanged('inventory atomic dirty settlement stale')
                    changed=self.db.execute("UPDATE wc_writers SET state='settled',revision=?,measurement=? WHERE token=? AND owner=? AND revision=? AND state='closed'",
                        (revision,'inventory:'+str(number),token,owner,expected_revision)).rowcount
                    if changed!=1:
                        raise CoverageChanged('captured writer changed before atomic settlement')
                    self.db.execute('DELETE FROM wc_scopes WHERE token=?',(token,))
                    consumed+=1
                cursor=rows[-1][0]
                if not captured.get('paged'):
                    break
            self.coverage._count('dirty',-consumed)
            self.db.execute("UPDATE inv_generations SET phase='published' WHERE id=?",(number,))
            self._put('published',number)
        self.overhead()
        return number

    def reset_step(self, number):
        try:
            return self._reset_step(number)
        finally:
            self.overhead()

    def _reset_step(self, number):
        """Rollback only an unpublished successor, in bounded indexed pages."""
        with self.coverage._transaction():
            if number != self.published+1:
                raise CoverageChanged('cannot reset published/pinned inventory')
            self.db.execute("UPDATE inv_generations SET phase='reset' WHERE id=?",(number,))
            for table,keys in (('inv_members',('path',)),('inv_inodes',('dev','ino','birth'))):
                columns=','.join(keys)
                rows=self.db.execute(f'SELECT {columns} FROM {table} WHERE start=? LIMIT ?', (number,PAGE)).fetchall()
                for key in rows:
                    where=' AND '.join(k+'=?' for k in keys)
                    self.db.execute(f'DELETE FROM {table} WHERE {where} AND start=?',(*key,number))
                ended=self.db.execute(f'SELECT {columns},start FROM {table} WHERE until=? LIMIT ?', (number,PAGE)).fetchall()
                for key in ended:
                    where=' AND '.join(k+'=?' for k in (*keys,'start'))
                    self.db.execute(f'UPDATE {table} SET until=NULL WHERE {where}',key)
                if rows or ended:
                    return False
            registrations=self.db.execute('SELECT token FROM inv_registrations WHERE generation=? LIMIT ?',(number,PAGE)).fetchall()
            for (token,) in registrations:
                self.db.execute('DELETE FROM inv_registrations WHERE generation=? AND token=?',(number,token))
            if registrations:
                return False
            self.db.execute('DELETE FROM inv_meta WHERE k=?',('capture:'+str(number),))
            pages=self.db.execute('SELECT key FROM inv_pages WHERE generation=? LIMIT ?',(number,PAGE)).fetchall()
            for (key,) in pages:
                self.db.execute('DELETE FROM inv_pages WHERE generation=? AND key=?',(number,key))
            if pages:
                return False
            self.db.execute('DELETE FROM inv_generations WHERE id=?',(number,))
        self.overhead()
        return True
