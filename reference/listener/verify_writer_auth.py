"""Exact Rust SQL, independently reconstructed HMAC and wrapper guards; not Rust execution."""
import contextlib, hmac, itertools, os, re, sqlite3, struct, subprocess, sys, tempfile
from pathlib import Path
from verify_writer_completion import SQL,connect,init,actual,state
A=dict(re.findall(r'const (\w+):&str="([^"]+)";',Path(__file__).with_name('writer_auth.rs').read_text()))
ID=b'S'*32; KEY=bytes([7])*32

def commitment(k,i):return hmac.digest(k,b'atto.listener.writer.key.v1\0'+i,'sha256')
def tag(k,i,e,t):return hmac.digest(k,b'atto.listener.writer.retire.v1\0'+i+struct.pack('>qq',e,t),'sha256')
def install(db,i,k):
    db.execute(A['AUTH_SCHEMA']);db.execute(A['AUTH_INSERT'],(i,commitment(k,i)))
def migrate(db,i=ID,k=KEY,crash=None):
    db.execute('BEGIN IMMEDIATE')
    try:
        r=db.execute(A['ROSTER']).fetchone()
        if r==(3,2,1,0,0,0):
            # execute statements separately: executescript implicitly commits in Python.
            for q in A['FLOOR_SCHEMA'].split(';'):
                if q:db.execute(q)
        elif r==(4,2,1,0,1,0):pass
        elif r==(5,2,0,1,1,1):
            row=db.execute(A['AUTH_READ']).fetchone()
            if row is None or row[0]!=i or not hmac.compare_digest(row[1],commitment(k,i)):raise ValueError('binding')
            db.commit();return True
        else:raise ValueError('roster')
        if i==bytes(32):raise ValueError('identity')
        if crash=='floor':os._exit(73)
        db.execute(A['RENAME'])
        if crash=='rename':os._exit(73)
        install(db,i,k)
        if crash=='binding':os._exit(73)
        db.commit()
        if crash=='commit':os._exit(73)
        return True
    except (sqlite3.Error,ValueError):db.rollback();return False

def legacy(db,v):
    db.executescript(SQL['SCHEMA'].replace('writer_policy_v2','writer_policy'))
    db.execute('INSERT INTO writer_policy VALUES(1,2,2)');db.execute(SQL['ENQUEUE'],(2,2));db.execute(SQL['EFFECT'],(1,1))
    if v==1:db.execute('DROP TABLE writer_retirement')
def verify():
    checks=0
    with contextlib.closing(connect()) as db:
        init(db);install(db,ID,KEY)
        actual(db,('enqueue',0,1));actual(db,('complete',1,1))
        for i,k,e,t,si,sk,se,st in itertools.product((ID,b'D'*32),(KEY,b'x'*32),(0,1),(0,1,2),(ID,b'D'*32),(KEY,b'x'*32),(0,1),(0,1,2)):
            row=db.execute(A['AUTH_READ']).fetchone();a=tag(sk,si,se,st)
            got=e>=0 and t>=e and i==row[0] and hmac.compare_digest(commitment(k,i),row[1]) and hmac.compare_digest(a,tag(k,i,e,t))
            want=i==si==ID and k==sk==KEY and e==se and t==st and e<=t
            assert got==want;checks+=1
    crashes=0;legacy_rejects=0
    for mode,v,phase in itertools.product(('DELETE','WAL'),(1,2),('floor','rename','binding','commit')):
        with tempfile.TemporaryDirectory() as tmp:
            p=str(Path(tmp)/'db');db=connect(p);db.execute('PRAGMA journal_mode='+mode);legacy(db,v);before=list(db.iterdump());db.close()
            c=subprocess.run([sys.executable,__file__,'child',p,phase],timeout=5);assert c.returncode==73
            with contextlib.closing(connect(p)) as db:
                if phase!='commit':assert list(db.iterdump())==before
                assert migrate(db);assert state(db)==(2,((2,2),),((1,1),));assert db.execute(SQL['FLOOR']).fetchone()==(0,)
                assert not migrate(db,b'D'*32);assert not migrate(db,ID,b'x'*32)
                try:db.execute('UPDATE writer_policy SET high=3')
                except sqlite3.Error:legacy_rejects+=1
                else:raise AssertionError('legacy policy still accessible')
                assert db.execute('PRAGMA integrity_check').fetchone()==('ok',);crashes+=1
    for ddl in ('CREATE TABLE extra(x)','CREATE VIEW extra AS SELECT 1','CREATE TRIGGER extra AFTER UPDATE ON writer_policy BEGIN SELECT 1; END'):
        with contextlib.closing(connect()) as db:
            legacy(db,2);db.execute(ddl);before=list(db.iterdump());assert not migrate(db);assert list(db.iterdump())==before
    print('AUTH',checks,'CRASH',crashes,'LEGACY_REJECT',legacy_rejects,'EXTRA_SCHEMA',3)
if __name__=='__main__':
    if len(sys.argv)>1:migrate(connect(sys.argv[2]),crash=sys.argv[3]);sys.exit(2)
    verify()
