"""Offline v3 migration: exact schema and two distinct permanent lock identities.
Trusted local filesystem, trusted DB, no concurrent path replacement or legacy readers.
Device/inode bindings are local deployment identities, not portable backup identities.
"""
import contextlib, fcntl, os, sqlite3, stat, tempfile, subprocess, sys, time
from pathlib import Path
from anchor_v2 import SCHEMA as V2, load_row, connect, token, MAX, setup, migrate, KEY, IDENT, grant, recover
from runtime_seal import open_sealed
from writer_gate import provision_gate
V3="CREATE TABLE anchor_v3(id INTEGER PRIMARY KEY CHECK(id=1), revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>=1), certificate BLOB NOT NULL CHECK(typeof(certificate)='blob' AND length(certificate)=112), gate_dev TEXT NOT NULL, gate_ino TEXT NOT NULL, data_dev TEXT NOT NULL, data_ino TEXT NOT NULL)"

def schema(db):
    return db.execute("SELECT type,name,sql FROM sqlite_master ORDER BY type,name").fetchall()

def version(db):
    s=schema(db)
    if s==[('table','anchor_v2',V2)]:return 2
    if s==[('table','anchor_v3',V3)]:return 3
    raise ValueError('unexpected schema objects')

@contextlib.contextmanager
def lock_fd(path,exclusive):
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    try:
        s=os.fstat(fd)
        if not stat.S_ISREG(s.st_mode) or s.st_nlink!=1:raise ValueError('invalid lock')
        fcntl.flock(fd,(fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)|fcntl.LOCK_NB)
        yield (str(s.st_dev),str(s.st_ino))
    finally:os.close(fd)

@contextlib.contextmanager
def pair(gate,data,exclusive,timeout=1.0):
    if not 0<=timeout<=30:raise ValueError('invalid timeout')
    with contextlib.ExitStack() as stack:
        # Reject same inode before attempting the second lock (including aliases).
        with lock_fd(gate,exclusive) as g:
            s=data.lstat()
            if g==(str(s.st_dev),str(s.st_ino)):raise ValueError('aliased locks')
            deadline=time.monotonic()+timeout
            while True:
                try:d=stack.enter_context(lock_fd(data,exclusive));break
                except BlockingIOError:
                    remaining=deadline-time.monotonic()
                    if not exclusive or remaining<=0:raise
                    time.sleep(min(0.005,remaining))
            if g==d:raise ValueError('aliased locks')
            if exclusive:yield g+d;return
        yield g+d

def load_v3(db,ids,key,identity):
    if version(db)!=3:raise ValueError('version')
    rows=db.execute('SELECT * FROM anchor_v3').fetchall()
    if len(rows)!=1:raise ValueError('roster')
    i,r,c,*stored=rows[0]
    if type(i)!=int or i!=1 or type(r)!=int or not 1<=r<=MAX or type(c)!=bytes or tuple(stored)!=ids:raise ValueError('row or lock identity')
    return r,c,token(c,key,identity)

def migrate_v3(path,gate,data,key,identity,crash=None):
    with pair(gate,data,True) as ids,contextlib.closing(connect(path)) as db:
        db.execute('BEGIN IMMEDIATE');v=version(db)
        if v==2:
            r,c,_=load_row(db,2,key,identity)
            db.execute(V3)
            if crash=='created':os._exit(73)
            db.execute('INSERT INTO anchor_v3 VALUES(1,?,?,?,?,?,?)',(r,c,*ids))
            if crash=='copied':os._exit(73)
            db.execute('DROP TABLE anchor_v2')
            if crash=='dropped':os._exit(73)
        else:r,c,_=load_v3(db,ids,key,identity)
        assert load_v3(db,ids,key,identity)[:2]==(r,c)
        db.commit()
        if crash=='committed':os._exit(73)
        return r,c

@contextlib.contextmanager
def open_v3(path,gate,data,root,key,identity):
    with pair(gate,data,False) as ids,contextlib.closing(connect(path)) as db:
        db.execute('BEGIN');r,c,_=load_v3(db,ids,key,identity)
        with open_sealed(root,key,identity,c) as snap:yield r,snap
        db.rollback()

def publish_v3(path,gate,data,key,identity,expected,cert,timeout=1.0):
    try:
        t=token(cert,key,identity)
        if type(expected)!=int or not 1<=expected<MAX:return False
        with pair(gate,data,True,timeout) as ids,contextlib.closing(connect(path)) as db:
            db.execute('BEGIN IMMEDIATE');r,c,prior=load_v3(db,ids,key,identity)
            if r==expected+1 and cert==c:db.commit();return True
            if r!=expected or t<=prior:return False
            if db.execute('UPDATE anchor_v3 SET revision=?,certificate=? WHERE id=1 AND revision=?',(r+1,cert,r)).rowcount!=1:raise ValueError('CAS')
            db.commit();return True
    except (OSError,sqlite3.Error,ValueError):return False

def denied(fn):
    try:fn()
    except (OSError,sqlite3.Error,ValueError):return True
    return False

def fixture(p,mode):
    db,data,a=setup(p,mode);gate=p/'gate';provision_gate(gate);migrate(db,data,KEY,IDENT)
    return db,gate,data,a

def verify():
    from anchor_v2 import publish_v2,open_v2
    from writer_gate import publish_gated,open_gated
    b=grant(KEY,IDENT,2,1,b'b');checks=crashes=0
    for mode in ('DELETE','WAL'):
        # Every malformed-schema variant is refused, with no logical mutation.
        for ddl in ('CREATE TABLE extra(x)','CREATE VIEW extra AS SELECT * FROM anchor_v2','CREATE TRIGGER extra AFTER UPDATE ON anchor_v2 BEGIN SELECT 1; END','CREATE INDEX extra ON anchor_v2(revision)'):
            with tempfile.TemporaryDirectory() as tmp:
                db,g,d,a=fixture(Path(tmp),mode)
                with contextlib.closing(connect(db)) as c:c.execute(ddl);before=list(c.iterdump())
                assert denied(lambda:migrate_v3(db,g,d,KEY,IDENT))
                with contextlib.closing(connect(db)) as c:assert list(c.iterdump())==before
                checks+=1
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);db,g,d,a=fixture(p,mode);root=p/'snapshot';root.mkdir();assert recover(root,KEY,IDENT,1,1,b'a',a)
            assert migrate_v3(db,g,d,KEY,IDENT)==(1,a);assert migrate_v3(db,g,d,KEY,IDENT)==(1,a)
            def startup(fn,*args):
                with fn(*args):pass
            assert denied(lambda:startup(open_v2,db,d,root,KEY,IDENT));assert denied(lambda:startup(open_gated,db,g,d,root,KEY,IDENT))
            assert not publish_v2(db,d,KEY,IDENT,1,b);assert not publish_gated(db,g,d,KEY,IDENT,1,b)
            with open_v3(db,g,d,root,KEY,IDENT) as x,open_v3(db,g,d,root,KEY,IDENT) as y:
                assert x==y==(1,(1,1,b'a'));assert not publish_v3(db,g,d,KEY,IDENT,1,b,0)
            for gg,dd in ((d,g),(g,g),(d,d)):
                assert not publish_v3(db,gg,dd,KEY,IDENT,1,b);assert denied(lambda:startup(open_v3,db,gg,dd,root,KEY,IDENT));checks+=2
            for path in (g,d):
                old=path.with_suffix('.old');path.rename(old);path.touch()
                assert not publish_v3(db,g,d,KEY,IDENT,1,b);assert denied(lambda:startup(open_v3,db,g,d,root,KEY,IDENT));checks+=2
                path.unlink();old.rename(path)
            assert publish_v3(db,g,d,KEY,IDENT,1,b);assert publish_v3(db,g,d,KEY,IDENT,1,b)
            assert denied(lambda:startup(open_v3,db,g,d,root,KEY,IDENT))
        for phase in ('created','copied','dropped','committed'):
            with tempfile.TemporaryDirectory() as tmp:
                db,g,d,a=fixture(Path(tmp),mode)
                r=subprocess.run([sys.executable,__file__,'child',str(db),str(g),str(d),phase],timeout=10);assert r.returncode==73
                with contextlib.closing(connect(db)) as c:
                    assert version(c)==(3 if phase=='committed' else 2);assert c.execute('PRAGMA integrity_check').fetchone()==('ok',)
                assert migrate_v3(db,g,d,KEY,IDENT)==(1,a);assert not publish_v2(db,d,KEY,IDENT,1,b);crashes+=1
        print('INTEGRATION',mode,flush=True)
    print('NEGATIVE_CHECKS',checks,'CRASHES',crashes)
if __name__=='__main__':
    if len(sys.argv)>1:migrate_v3(Path(sys.argv[2]),Path(sys.argv[3]),Path(sys.argv[4]),KEY,IDENT,sys.argv[5]);sys.exit(2)
    verify()
