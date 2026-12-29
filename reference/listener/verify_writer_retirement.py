"""Extract exact SQL from Rust; bounded composition, not Rust execution."""
import itertools,collections,subprocess,sys,tempfile,os
from pathlib import Path
from verify_writer_completion import SQL,connect,init,state,load,actual,oracle,MAX,CAP

def snap(db):return (db.execute(SQL['FLOOR']).fetchone()[0],*state(db))
def reset(db,s):
    f,h,p,e=s;load(db,(h,p,e));db.execute(SQL['RETIRE'],(f,db.execute(SQL['FLOOR']).fetchone()[0]))
def retire(db,x,t,mut=None,crash=None):
    db.execute('BEGIN IMMEDIATE');f,h,p,e=snap(db)
    ok=(x==f or mut=='cas') and (f<=t or mut=='regress') and t<=h and (not db.execute(SQL['BLOCK'],(t,)).fetchone()[0] or mut=='pending')
    if ok:
        n=db.execute(SQL['RETAINED'],(t,)).fetchone()[0]
        if mut!='prune':assert db.execute(SQL['PRUNE'],(t,)).rowcount==n
        if crash=='prune':os._exit(73)
        assert db.execute(SQL['RETIRE'],(t,f)).rowcount==1
        if crash=='floor':os._exit(73)
        db.commit()
        if crash=='commit':os._exit(73)
    else:db.rollback()
    return ok,snap(db)
def model(s,a):
    f,h,p,e=s;k,x,t=a
    if k=='retire':
        ok=x==f and f<=t<=h and all(i>t for i,_ in p)
        return (True,(t,h,p,tuple(r for r in e if r[0]>t))) if ok else (False,s)
    if k!='enqueue' and x<=f:return False,s
    ok,n=oracle((h,p,e),a);return ok,(f,*n)
def verify():
    db=connect();init(db);start=snap(db);seen={start};q=collections.deque([start]);n=0;mut=dict.fromkeys(('cas','regress','pending','prune'),0)
    actions=list(itertools.product(('enqueue','complete','cancel'),range(MAX+1),(0,1,2)))+list(itertools.product(('retire',),range(MAX+1),range(MAX+2)))
    while q:
        s=q.popleft()
        for a in actions:
            reset(db,s);k,x,t=a;want=model(s,a)
            if k=='retire':got=retire(db,x,t)
            elif k!='enqueue' and x<=s[0]:got=False,snap(db)
            else:ok,_=actual(db,a);got=ok,snap(db)
            assert got==want,(s,a,got,want);n+=1
            f,h,p,e=want[1];assert 0<=f<=h and all(i>f for i,_ in p+e) and len(p)+len(e)<=CAP
            if k=='retire':
                for m in mut:reset(db,s);mut[m]+=retire(db,x,t,m)!=want
            if want[1] not in seen:seen.add(want[1]);q.append(want[1])
    assert all(mut.values());print('MODEL',len(seen),n,mut,flush=True)
    crashes=0
    for mode,phase in itertools.product(('DELETE','WAL'),('prune','floor','commit')):
        with tempfile.TemporaryDirectory() as tmp:
            p=str(Path(tmp)/'db');db=connect(p);db.execute('PRAGMA journal_mode='+mode);init(db);actual(db,('enqueue',0,1));actual(db,('complete',1,1));before=snap(db);db.close()
            c=subprocess.run([sys.executable,__file__,'child',p,phase],timeout=5);assert c.returncode==73
            db=connect(p);assert snap(db)==(model(before,('retire',0,1))[1] if phase=='commit' else before);assert db.execute('PRAGMA integrity_check').fetchone()==('ok',)
            f=snap(db)[0];assert retire(db,f,1)[0];assert actual(db,('complete',1,1))[0] is False;assert actual(db,('enqueue',1,2))[0];db.close();crashes+=1
    db=connect();init(db);db.execute('UPDATE writer_policy_v2 SET high=257,capacity=257');db.executemany(SQL['EFFECT'],[(i,1) for i in range(1,258)])
    assert db.execute(SQL['RETAINED'],(257,)).fetchone()==(257,);assert db.execute(SQL['RETAINED'],(256,)).fetchone()==(256,)
    print('CRASH',crashes,'BATCH_COUNT_BOUNDARY',2)
if __name__=='__main__':
    if len(sys.argv)>1:retire(connect(sys.argv[2]),0,1,crash=sys.argv[3]);sys.exit(2)
    verify()
