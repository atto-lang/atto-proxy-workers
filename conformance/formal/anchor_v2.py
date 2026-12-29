"""Offline anchor migration; private directory, permanent shared lock, trusted storage.
Old processes must be quiescent before migration; legacy SQL cannot address v2 afterward.
"""
import contextlib, os, sqlite3, sys, tempfile, subprocess, itertools
from pathlib import Path
from freshness import connect, token, publish, open_fresh, MAX, KEY, IDENT, grant, recover
from shared_anchor import reservation, provision_shared, open_shared, publish_shared
from runtime_seal import open_sealed
SCHEMA="CREATE TABLE anchor_v2(id INTEGER PRIMARY KEY CHECK(id=1), revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>=1), certificate BLOB NOT NULL CHECK(typeof(certificate)='blob' AND length(certificate)=112))"

def version(db):
    rows=db.execute("SELECT name,type FROM sqlite_master WHERE name IN ('anchor','anchor_v2')").fetchall()
    if rows==[('anchor','table')]:return 1
    if rows==[('anchor_v2','table')]:return 2
    raise ValueError('missing or ambiguous anchor schema')

def load_row(db,v,key,identity):
    if version(db)!=v:raise ValueError('anchor version')
    rows=db.execute('SELECT id,revision,certificate FROM '+('anchor' if v==1 else 'anchor_v2')).fetchall()
    if len(rows)!=1:raise ValueError('invalid roster')
    i,r,c=rows[0]
    if type(i)!=int or i!=1 or type(r)!=int or not 1<=r<=MAX or type(c)!=bytes:raise ValueError('invalid row')
    return r,c,token(c,key,identity)

def migrate(path,lock,key,identity,crash=None):
    # Explicit offline operation. A missing or replaced lock is not repaired.
    with reservation(lock,True),contextlib.closing(connect(path)) as db:
        db.execute('BEGIN IMMEDIATE');v=version(db);r,c,_=load_row(db,v,key,identity)
        if v==1:
            db.execute(SCHEMA)
            if crash=='created':os._exit(73)
            db.execute('INSERT INTO anchor_v2 VALUES(1,?,?)',(r,c))
            if crash=='copied':os._exit(73)
            db.execute('DROP TABLE anchor')
            if crash=='dropped':os._exit(73)
            assert load_row(db,2,key,identity)[:2]==(r,c)
        db.commit()
        if crash=='committed':os._exit(73)
        return r,c

def publish_v2(path,lock,key,identity,expected,cert):
    try:
        t=token(cert,key,identity)
        if type(expected)!=int or not 1<=expected<MAX:return False
        with reservation(lock,True),contextlib.closing(connect(path)) as db:
            db.execute('BEGIN IMMEDIATE');r,old,prior=load_row(db,2,key,identity)
            if r==expected+1 and cert==old:db.commit();return True
            if r!=expected or t<=prior:return False
            if db.execute('UPDATE anchor_v2 SET revision=?,certificate=? WHERE id=1 AND revision=?',(r+1,cert,r)).rowcount!=1:raise ValueError('CAS')
            db.commit();return True
    except (OSError,sqlite3.Error,ValueError):return False

@contextlib.contextmanager
def open_v2(path,lock,root,key,identity):
    with reservation(lock,False),contextlib.closing(connect(path)) as db:
        db.execute('BEGIN');r,cert,_=load_row(db,2,key,identity)
        with open_sealed(root,key,identity,cert) as snap:yield r,snap
        db.rollback()

def denied(fn):
    try:fn()
    except (OSError,sqlite3.Error,ValueError):return True
    return False

def setup(p,mode):
    db=p/'anchor.db';lock=p/'anchor.lock';a=grant(KEY,IDENT,1,1,b'a')
    provision_shared(db,lock,KEY,IDENT,a)
    with contextlib.closing(connect(db)) as c:assert c.execute('PRAGMA journal_mode='+mode).fetchone()[0].upper()==mode
    return db,lock,a

def verify():
    checks=0;mutants=[0,0,0]
    a=grant(KEY,IDENT,1,1,b'a');b=grant(KEY,IDENT,2,1,b'b')
    # Deliberately malformed legacy schemas and split/missing tables.
    for v,ids,rev,cert in itertools.product((0,1,2,3),((),(1,),(2,),(1,2),(1,1)),(0,1,MAX,'1',1.5),(a,b,bytes(112),'bad')):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);db=p/'a';lock=p/'lock';lock.touch()
            with sqlite3.connect(db) as c:
                for table,bit in [('anchor',1),('anchor_v2',2)]:
                    if v&bit:
                        c.execute('CREATE TABLE '+table+'(id,revision,certificate)');c.executemany('INSERT INTO '+table+' VALUES(?,?,?)',[(i,rev,cert) for i in ids])
            want=v in (1,2) and ids==(1,) and type(rev)==int and rev>=1 and cert in (a,b)
            with contextlib.closing(connect(db)) as c:before=c.iterdump();before=list(before)
            got=not denied(lambda:migrate(db,lock,KEY,IDENT));assert got==want,(v,ids,rev,cert,got,want)
            with contextlib.closing(connect(db)) as c:
                if got:assert version(c)==2 and load_row(c,2,KEY,IDENT)[:2]==(rev,cert)
                else:assert list(c.iterdump())==before
            base=type(rev)==int and rev>=1 and cert in (a,b)
            mutants[0]+=not want and v in (1,2) and 1 in ids and base
            mutants[1]+=not want and v==3 and ids==(1,) and base
            mutants[2]+=not want and v in (1,2) and ids==(1,) and type(rev)==int and rev>=1 and cert==bytes(112)
            checks+=1
    assert all(mutants);print('MIGRATION_MODEL',checks,mutants)
    for mode in ('DELETE','WAL'):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);db,lock,a=setup(p,mode);root=p/'snapshot';root.mkdir();assert recover(root,KEY,IDENT,1,1,b'a',a)
            # Open idle legacy connection before migration; its old statement must fail afterward.
            with contextlib.closing(connect(db)) as old:
                assert old.execute('SELECT revision FROM anchor').fetchone()==(1,)
                assert migrate(db,lock,KEY,IDENT)==(1,a);assert migrate(db,lock,KEY,IDENT)==(1,a)
                assert denied(lambda:old.execute('UPDATE anchor SET revision=2'))
                assert not publish(db,KEY,IDENT,1,b);assert not publish_shared(db,lock,KEY,IDENT,1,b)
                with open_v2(db,lock,root,KEY,IDENT) as x,open_v2(db,lock,root,KEY,IDENT) as y:
                    assert x==y==(1,(1,1,b'a'));assert not publish_v2(db,lock,KEY,IDENT,1,b);assert not publish(db,KEY,IDENT,1,b)
                assert publish_v2(db,lock,KEY,IDENT,1,b);assert publish_v2(db,lock,KEY,IDENT,1,b)
                assert not publish_v2(db,lock,KEY,IDENT,2,a)
                def startup():
                    with open_v2(db,lock,root,KEY,IDENT):pass
                assert denied(startup)
                lock.unlink();assert not publish_v2(db,lock,KEY,IDENT,2,b);assert denied(startup)
        print('INTEGRATION',mode,'legacy bypass blocked')
    crashes=0
    for mode,phase in itertools.product(('DELETE','WAL'),('created','copied','dropped','committed')):
        with tempfile.TemporaryDirectory() as tmp:
            db,lock,a=setup(Path(tmp),mode)
            r=subprocess.run([sys.executable,__file__,'child',str(db),str(lock),phase],timeout=10);assert r.returncode==73
            with contextlib.closing(connect(db)) as c:
                assert version(c)==(2 if phase=='committed' else 1);assert c.execute('PRAGMA integrity_check').fetchone()==('ok',)
            assert migrate(db,lock,KEY,IDENT)==(1,a);assert not publish(db,KEY,IDENT,1,b);crashes+=1
    print('CRASH',crashes)
if __name__=='__main__':
    if len(sys.argv)>1:migrate(Path(sys.argv[2]),Path(sys.argv[3]),KEY,IDENT,sys.argv[4]);sys.exit(2)
    verify()
