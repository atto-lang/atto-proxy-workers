"""Bounded persistent FIFO writer queue; trusted authenticated caller and drain witness.
Not integrated with filesystem locks: caller must serialize reader admission and
retain the exclusive effect fence through release. No automatic crash takeover.
"""
import collections, contextlib, itertools, os, sqlite3, subprocess, sys, tempfile
from pathlib import Path
MAX=3
CAP=2
SCHEMA='''CREATE TABLE counter(id INTEGER PRIMARY KEY CHECK(id=1), high INTEGER NOT NULL CHECK(high BETWEEN 0 AND 3));
CREATE TABLE queue(ticket INTEGER PRIMARY KEY CHECK(ticket BETWEEN 1 AND 3), owner INTEGER NOT NULL CHECK(owner>0), active INTEGER NOT NULL CHECK(active IN (0,1)));
CREATE UNIQUE INDEX one_active ON queue(active) WHERE active=1;
INSERT INTO counter VALUES(1,0);'''
ENQUEUE='INSERT INTO queue VALUES(?,?,0)'
ACTIVATE='UPDATE queue SET active=1 WHERE ticket=? AND owner=? AND active=0 AND ticket=(SELECT MIN(ticket) FROM queue)'
CANCEL='DELETE FROM queue WHERE ticket=? AND owner=? AND active=0'
RELEASE='DELETE FROM queue WHERE ticket=? AND owner=? AND active=1'
def connect(path=':memory:'):
    db=sqlite3.connect(path,isolation_level=None,timeout=5);db.execute('PRAGMA synchronous=FULL');return db
def read(db):return (db.execute('SELECT high FROM counter').fetchone()[0],tuple(db.execute('SELECT ticket,owner,active FROM queue ORDER BY ticket')))
def load(db,s):
    db.execute('UPDATE counter SET high=?',(s[0],));db.execute('DELETE FROM queue');db.executemany(ENQUEUE.replace('0)','?)'),s[1])
def apply(db,a,mut=None,crash=None):
    k,t,o,auth,quiet=a;db.execute('BEGIN IMMEDIATE');ok=False
    try:
        if auth and o>0:
            h,rows=read(db)
            if k=='enqueue' and (t==h or mut=='replay') and h<MAX and len(rows)<CAP:
                db.execute(ENQUEUE,(h+1,o));db.execute('UPDATE counter SET high=high+1');ok=True
            elif k=='activate' and quiet and rows and not any(r[2] for r in rows):
                sql=ACTIVATE if mut!='skip_head' else ACTIVATE.split(' AND ticket=')[0]
                ok=db.execute(sql,(t,o)).rowcount==1
            elif k=='cancel':ok=db.execute(CANCEL if mut!='cancel_active' else CANCEL.replace(' AND active=0',''),(t,o)).rowcount==1
            elif k=='release' and (quiet or mut=='no_quiet'):ok=db.execute(RELEASE,(t,o)).rowcount==1
        if ok:
            if crash=='before':os._exit(73)
            db.commit()
            if crash=='after':os._exit(73)
        else:db.rollback()
    except BaseException:db.rollback();raise
    return ok,read(db)
def oracle(s,a):
    h,rows=s;k,t,o,auth,q=a
    if auth and o>0:
        if k=='enqueue' and t==h and h<MAX and len(rows)<CAP:return True,(h+1,rows+((h+1,o,0),))
        for i,(ticket,owner,active) in enumerate(rows):
            if (t,o)!=(ticket,owner):continue
            if k=='activate' and q and i==0 and not active:return True,(h,((t,o,1),)+rows[1:])
            if (k=='cancel' and not active) or (k=='release' and active and q):return True,(h,rows[:i]+rows[i+1:])
    return False,s
def verify():
    actions=list(itertools.product(('enqueue','activate','cancel','release'),range(MAX+1),(0,1,2),(False,True),(False,True)))
    mutants={'replay':'enqueue','skip_head':'activate','cancel_active':'cancel','no_quiet':'release'};counts=dict.fromkeys(mutants,0)
    start=(0,());seen={start};todo=collections.deque([start]);checks=0
    with contextlib.closing(connect()) as db:
        db.executescript(SCHEMA)
        while todo:
            s=todo.popleft()
            for a in actions:
                load(db,s);want=oracle(s,a);got=apply(db,a);assert got==want,(s,a,got,want);checks+=1
                for m,k in mutants.items():
                    if a[0]==k:load(db,s);counts[m]+=apply(db,a,m)!=want
                n=want[1];assert n[0]>=s[0] and len(n[1])<=CAP and sum(r[2] for r in n[1])<=1
                assert all(not r[2] or i==0 for i,r in enumerate(n[1]))
                if n not in seen:seen.add(n);todo.append(n)
    assert all(counts.values());print('MODEL',len(seen),checks,counts,flush=True)
    exits=0
    for mode,k,phase in itertools.product(('DELETE','WAL'),('enqueue','activate','cancel','release'),('before','after')):
        with tempfile.TemporaryDirectory() as tmp:
            p=str(Path(tmp)/'q.db')
            with contextlib.closing(connect(p)) as db:
                assert db.execute('PRAGMA journal_mode='+mode).fetchone()[0].upper()==mode;db.executescript(SCHEMA)
                if k!='enqueue':assert apply(db,('enqueue',0,1,True,True))[0]
                if k=='release':assert apply(db,('activate',1,1,True,True))[0]
                before=read(db)
            t=0 if k=='enqueue' else 1;a=(k,t,1,True,True)
            child=subprocess.run([sys.executable,__file__,'child',p,k,str(t),phase],timeout=5);assert child.returncode==73
            with contextlib.closing(connect(p)) as db:
                assert read(db)==(oracle(before,a)[1] if phase=='after' else before);assert db.execute('PRAGMA integrity_check').fetchone()==('ok',)
            exits+=1
    print('CRASH',exits)
if __name__=='__main__':
    if len(sys.argv)>1:
        _,_,path,k,t,phase=sys.argv;apply(connect(path),(k,int(t),1,True,True),crash=phase);sys.exit(2)
    verify()
