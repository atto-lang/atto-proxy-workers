"""Execute destination schema migration SQL against SQLite, not the Rust wrapper."""
import itertools, sqlite3, tempfile, subprocess, sys
from pathlib import Path
ROSTER="SELECT count(*),coalesce(sum(name='destination_policy' AND type='table'),0),coalesce(sum(name='accepted' AND type='table'),0),coalesce(sum(name='accepted_v2' AND type='table'),0) FROM sqlite_master WHERE name COLLATE NOCASE IN ('destination_policy','accepted','accepted_v2')"
SCHEMA="CREATE TABLE accepted(id TEXT NOT NULL,epoch INTEGER NOT NULL CHECK(epoch>0),fence INTEGER NOT NULL CHECK(fence>0),payload BLOB NOT NULL,PRIMARY KEY(id,epoch));"
COLUMN="ALTER TABLE accepted ADD COLUMN committed INTEGER NOT NULL DEFAULT 1 CHECK(typeof(committed)='integer' AND committed IN (0,1));"
RENAME="ALTER TABLE accepted RENAME TO accepted_v2;"
VALID="SELECT EXISTS(SELECT 1 FROM accepted_v2 WHERE typeof(committed)!='integer' OR committed NOT IN (0,1))"
POLICY="CREATE TABLE destination_policy(id INTEGER PRIMARY KEY)"

def connect(path=':memory:'):
    return sqlite3.connect(path,isolation_level=None,timeout=5)
def migrate(db,phase=None):
    db.execute('BEGIN IMMEDIATE')
    try:
        r=db.execute(ROSTER).fetchone()
        if r==(0,0,0,0):db.execute(POLICY);db.execute(SCHEMA)
        elif r not in ((2,1,1,0),(2,1,0,1)):raise ValueError('roster')
        if r!=(2,1,0,1):
            if not db.execute("SELECT EXISTS(SELECT 1 FROM pragma_table_info('accepted') WHERE name='committed')").fetchone()[0]:db.execute(COLUMN)
            if phase=='column':__import__('os')._exit(73)
            db.execute(RENAME)
            if phase=='rename':__import__('os')._exit(73)
        if db.execute(VALID).fetchone()[0]:raise ValueError('invalid committed flag')
        db.commit()
        if phase=='commit':__import__('os')._exit(73)
        return True
    except (sqlite3.Error,ValueError):db.rollback();return False

def verify():
    cases=0;denials=0
    for policy,old,new in itertools.product(('none','table','view'),('none','legacy','pending','bad','view'),('none','pending','bad','view')):
        db=connect()
        if policy=='table':db.execute(POLICY)
        elif policy=='view':db.execute('CREATE VIEW destination_policy AS SELECT 1')
        for name,kind in [('accepted',old),('accepted_v2',new)]:
            if kind=='none':continue
            if kind=='view':db.execute('CREATE VIEW '+name+' AS SELECT 1');continue
            db.execute(SCHEMA.replace('accepted',name))
            db.execute('INSERT INTO '+name+' VALUES(?,?,?,?)',('k',1,2,b'x'))
            if kind!='legacy':
                if kind=='bad':db.execute('ALTER TABLE '+name+' ADD COLUMN committed');db.execute('UPDATE '+name+' SET committed=2')
                else:db.execute(COLUMN.replace('accepted',name));db.execute('UPDATE '+name+' SET committed=0')
        before=list(db.iterdump())
        want=(policy,old,new)==('none','none','none') or policy=='table' and ((old in ('legacy','pending') and new=='none') or (old=='none' and new=='pending'))
        assert migrate(db)==want,(policy,old,new)
        if want:
            assert db.execute(ROSTER).fetchone()==(2,1,0,1)
            expect=[] if policy=='none' else [('k',1,2,b'x',int(old=='legacy'))]
            assert db.execute('SELECT * FROM accepted_v2').fetchall()==expect
            assert migrate(db)
            try:db.execute('UPDATE accepted SET fence=3')
            except sqlite3.Error:pass
            else:raise AssertionError('legacy write admitted')
        else:assert list(db.iterdump())==before;denials+=1
        cases+=1;db.close()
    print('ROSTER',cases,'REJECTED',denials,flush=True)
    crashes=0
    for mode,phase,legacy in itertools.product(('DELETE','WAL'),('column','rename','commit'),(False,True)):
        with tempfile.TemporaryDirectory() as tmp:
            path=str(Path(tmp)/'d.db');db=connect(path);db.execute('PRAGMA journal_mode='+mode);db.execute(POLICY);db.execute(SCHEMA);db.execute('INSERT INTO accepted VALUES(?,?,?,?)',('k',1,2,b'x'))
            if not legacy:db.execute(COLUMN);db.execute('UPDATE accepted SET committed=0')
            db.close()
            child=subprocess.run([sys.executable,__file__,'child',path,phase],timeout=5);assert child.returncode==73
            db=connect(path);assert db.execute(ROSTER).fetchone()==((2,1,0,1) if phase=='commit' else (2,1,1,0));assert db.execute('PRAGMA integrity_check').fetchone()==('ok',)
            assert migrate(db);assert db.execute('SELECT committed FROM accepted_v2').fetchone()==(int(legacy),);db.close();crashes+=1
    print('CRASH',crashes,flush=True)
    for mode in ('DELETE','WAL'):
        with tempfile.TemporaryDirectory() as tmp:
            path=str(Path(tmp)/'d.db');old=connect(path);old.execute('PRAGMA journal_mode='+mode);old.execute(POLICY);old.execute(SCHEMA);old.execute(COLUMN);old.execute('INSERT INTO accepted VALUES(?,?,?,?,?)',('k',1,2,b'x',0));assert old.execute('SELECT fence FROM accepted').fetchone()==(2,)
            db=connect(path);assert migrate(db)
            for sql in ('SELECT fence FROM accepted','UPDATE accepted SET fence=3','INSERT INTO accepted VALUES(\'q\',1,1,X\'78\',1)','DELETE FROM accepted'):
                try:old.execute(sql)
                except sqlite3.Error:pass
                else:raise AssertionError(sql)
            assert db.execute('SELECT fence,committed FROM accepted_v2').fetchone()==(2,0);old.close();db.close()
    print('LEGACY_SQL_REJECTIONS',8)
if __name__=='__main__':
    if len(sys.argv)>1:migrate(connect(sys.argv[2]),sys.argv[3]);sys.exit(2)
    if len(sys.argv)==1:verify()
