"""Execute literal Rust SQL with independent finite-state oracle; not Rust execution."""
import sqlite3,itertools,collections,re,sys,subprocess,tempfile
from pathlib import Path
SQL=dict(re.findall(r'const (\w+):&str="([^"]+)";',Path(__file__).with_name('writer_completion.rs').read_text()))
MAX=3;CAP=2

def connect(path=':memory:'):
    return sqlite3.connect(path,isolation_level=None,timeout=5)
def init(db):
    db.executescript(SQL['SCHEMA']);db.execute('INSERT INTO writer_policy_v2 VALUES(1,0,?)',(CAP,))
def state(db):
    return (db.execute(SQL['READ']).fetchone()[0],tuple(db.execute('SELECT * FROM writer_pending ORDER BY ticket')),tuple(db.execute('SELECT * FROM writer_effect ORDER BY ticket')))
def load(db,s):
    h,p,e=s;db.execute('UPDATE writer_policy_v2 SET high=?',(h,));db.execute('DELETE FROM writer_pending');db.execute('DELETE FROM writer_effect');db.executemany(SQL['ENQUEUE'],p);db.executemany(SQL['EFFECT'],e)
def actual(db,a,crash=None,mut=None):
    k,t,o=a;db.execute('BEGIN IMMEDIATE');ok=False
    h,cap=db.execute(SQL['READ']).fetchone();used=db.execute(SQL['COUNT']).fetchone()[0]
    if o>0:
        if k=='enqueue' and (t==h or mut=='replay') and h<MAX and (used<cap or mut=='capacity'):
            assert db.execute(SQL['ADVANCE'],(h,)).rowcount==1;db.execute(SQL['ENQUEUE'],(h+1,o));ok=True
        elif k=='complete' and t>0:
            prior=db.execute(SQL['LOOKUP'],(t,)).fetchone()
            if prior:ok=prior==(o,) or mut=='owner'
            elif db.execute(SQL['HEAD']).fetchone()==(t,o):
                db.execute(SQL['EFFECT'],(t,o))
                if crash=='effect':__import__('os')._exit(73)
                if mut!='release':assert db.execute(SQL['RELEASE'],(t,o)).rowcount==1
                if crash=='release':__import__('os')._exit(73)
                ok=True
        elif k=='cancel' and t>0:ok=db.execute(SQL['CANCEL'],(t,o)).rowcount==1
    if ok:db.commit()
    else:db.rollback()
    if crash=='commit':__import__('os')._exit(73)
    return ok,state(db)
def oracle(s,a):
    h,p,e=s;k,t,o=a
    if o>0:
        if k=='enqueue' and t==h and h<MAX and len(p)+len(e)<CAP:return True,(h+1,p+((h+1,o),),e)
        if k=='complete':
            if (t,o) in e:return True,s
            if p and p[0]==(t,o):return True,(h,p[1:],tuple(sorted(e+((t,o),))))
        if k=='cancel' and (t,o) in p:return True,(h,tuple(x for x in p if x!=(t,o)),e)
    return False,s

def verify():
    db=connect();init(db);start=(0,(),());seen={start};todo=collections.deque([start]);n=0;mut=dict.fromkeys(('replay','capacity','owner','release'),0)
    while todo:
        s=todo.popleft()
        for a in itertools.product(('enqueue','complete','cancel'),range(MAX+1),(0,1,2)):
            load(db,s);want=oracle(s,a);got=actual(db,a);assert got==want,(s,a,got,want);n+=1
            for m in mut:
                load(db,s);mut[m]+=actual(db,a,mut=m)!=want
            if want[1] not in seen:seen.add(want[1]);todo.append(want[1])
    assert all(mut.values());print('MODEL',len(seen),n,mut,flush=True)
    crashes=0
    for mode,phase in itertools.product(('WAL','DELETE'),('effect','release','commit')):
        with tempfile.TemporaryDirectory() as tmp:
            p=str(Path(tmp)/'db');db=connect(p);db.execute('PRAGMA journal_mode='+mode);init(db);actual(db,('enqueue',0,1));actual(db,('enqueue',1,2));before=state(db);db.close()
            c=subprocess.run([sys.executable,__file__,'child',p,phase],timeout=5);assert c.returncode==73
            db=connect(p);assert state(db)==(oracle(before,('complete',1,1))[1] if phase=='commit' else before);assert db.execute('PRAGMA integrity_check').fetchone()==('ok',)
            assert actual(db,('complete',1,1))[0];assert actual(db,('complete',1,1))[0];assert actual(db,('complete',2,2))[0];assert state(db)==(2,(),((1,1),(2,2)));db.close();crashes+=1
    print('CRASH',crashes)
if __name__=='__main__':
    if len(sys.argv)>1:actual(connect(sys.argv[2]),('complete',1,1),sys.argv[3]);sys.exit(2)
    verify()
