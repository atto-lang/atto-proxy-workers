"""Independent SQLite model of a single restore's execution slot.
Authentication, immutable restore token and truthful quiescence are assumptions.
The committed row is the effect; not a real filesystem restore.
"""
import collections, itertools, os, sqlite3, subprocess, sys, tempfile, threading
MAX=2
SCHEMA='CREATE TABLE slot(id INTEGER PRIMARY KEY CHECK(id=1), generation INTEGER NOT NULL CHECK(generation BETWEEN 0 AND 2), worker INTEGER NOT NULL CHECK(worker>=0), committed INTEGER NOT NULL CHECK(committed IN (0,1)), CHECK(committed=0 OR worker>0))'
READ='SELECT generation,worker,committed FROM slot WHERE id=1'
CLAIM='UPDATE slot SET generation=generation+1,worker=? WHERE id=1 AND worker=0 AND committed=0 AND generation=? AND generation<?'
COMMIT='UPDATE slot SET committed=1 WHERE id=1 AND generation=? AND worker=? AND committed=0'
ABORT='UPDATE slot SET worker=0 WHERE id=1 AND generation=? AND worker=? AND committed=0'
START=(0,0,0)
def connect(path=':memory:'):
    db=sqlite3.connect(path,isolation_level=None,timeout=5);db.execute('PRAGMA synchronous=FULL');return db
def init(db):
    db.execute(SCHEMA);db.execute('INSERT INTO slot VALUES(1,0,0,0)')
def apply(db,a,mut=None,persist=True):
    kind,g,w,auth,quiet=a;db.execute('BEGIN IMMEDIATE');ok=False
    if auth and w>0:
        if kind=='claim':
            sql=CLAIM if mut!='steal' else CLAIM.replace('worker=0 AND ','')
            ok=db.execute(sql,(w,g,MAX)).rowcount==1
        elif kind=='commit':
            sql=COMMIT;args=(g,w)
            if mut=='wrong_worker':sql=sql.replace(' AND worker=?',' AND worker>0');args=(g,)
            if mut=='stale_generation':sql=sql.replace('generation=? AND ','');args=(w,)
            ok=db.execute(sql,args).rowcount==1
        elif kind=='abort' and (quiet or mut=='no_quiescence'):
            ok=db.execute(ABORT,(g,w)).rowcount==1
    if persist:db.commit()
    else:db.rollback()
    return ok,db.execute(READ).fetchone()
def model(s,a):
    g,w,c=s;k,n,p,auth,q=a
    if auth and p>0:
        if k=='claim' and w==0 and c==0 and n==g and g<MAX:return True,(g+1,p,c)
        if k=='commit' and w==p and n==g and c==0:return True,(g,w,1)
        if k=='abort' and w==p and n==g and c==0 and q:return True,(g,0,0)
    return False,s
def verify():
    actions=list(itertools.product(('claim','commit','abort'),range(MAX+1),range(3),(False,True),(False,True)))
    seen={START};q=collections.deque([START]);mutants=dict.fromkeys(('steal','wrong_worker','stale_generation','no_quiescence'),0);checks=0
    db=connect();init(db)
    while q:
        s=q.popleft()
        for a in actions:
            want=model(s,a)
            for m in (None,*mutants):
                db.execute('UPDATE slot SET generation=?,worker=?,committed=? WHERE id=1',s)
                got=apply(db,a,m)
                if m is None:assert got==want,(s,a,got,want);checks+=1
                else:mutants[m]+=got!=want
            if want[1] not in seen:seen.add(want[1]);q.append(want[1])
    db.close();assert all(mutants.values());print('MODEL',len(seen),checks,mutants)
    races=crashes=0
    with tempfile.TemporaryDirectory() as root:
        for mode in ('DELETE','WAL'):
            for i in range(32):
                p=f'{root}/{mode}-{i}.db';db=connect(p);assert db.execute('PRAGMA journal_mode='+mode).fetchone()[0].upper()==mode;init(db);db.close()
                bar=threading.Barrier(2);out=[];errs=[]
                def worker(w):
                    try:
                        conn=connect(p);bar.wait(5);out.append((w,apply(conn,('claim',0,w,True,False))[0]));conn.close()
                    except BaseException as e:errs.append(e)
                ts=[threading.Thread(target=worker,args=(w,)) for w in (1,2)]
                for t in ts:t.start()
                for t in ts:t.join(10)
                assert not errs and len(out)==2 and sum(ok for _,ok in out)==1
                winner=next(w for w,ok in out if ok);db=connect(p)
                assert not apply(db,('commit',1,3-winner,True,False))[0]
                assert not apply(db,('abort',1,winner,True,False))[0]
                assert apply(db,('abort',1,winner,True,True))[0]
                assert apply(db,('claim',1,winner,True,False))[0]
                assert not apply(db,('commit',1,winner,True,False))[0]
                assert apply(db,('commit',2,winner,True,False))[0]
                assert not apply(db,('commit',2,winner,True,False))[0]
                db.close();races+=1
            for kind,persist in itertools.product(('claim','commit','abort'),(0,1)):
                p=f'{root}/{mode}-{kind}-{persist}.db';db=connect(p);db.execute('PRAGMA journal_mode='+mode);init(db)
                if kind!='claim':assert apply(db,('claim',0,1,True,False))[0]
                before=db.execute(READ).fetchone();db.close()
                result=subprocess.run([sys.executable,__file__,'child',p,kind,str(persist)]);assert result.returncode==73
                db=connect(p);a=(kind,0 if kind=='claim' else 1,1,True,True)
                assert db.execute(READ).fetchone()==(model(before,a)[1] if persist else before)
                assert db.execute('PRAGMA integrity_check').fetchone()==('ok',);db.close();crashes+=1
    print('RACES',races,'CRASHES',crashes)
if __name__=='__main__':
    if len(sys.argv)>1:
        _,_,p,k,persist=sys.argv;db=connect(p);db.execute('BEGIN IMMEDIATE')
        sql,args={'claim':(CLAIM,(1,0,MAX)),'commit':(COMMIT,(1,1)),'abort':(ABORT,(1,1))}[k]
        assert db.execute(sql,args).rowcount==1
        if int(persist):db.commit()
        os._exit(73)
    verify()
