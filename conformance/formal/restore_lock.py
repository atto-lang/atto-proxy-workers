"""Independent single-anchor SQLite reference. Auth and quiescence are modeled booleans."""
import sqlite3,itertools,collections,tempfile,os,threading,json
MAX=3
SCHEMA='CREATE TABLE anchor(singleton INTEGER PRIMARY KEY CHECK(singleton=1), revision INTEGER NOT NULL CHECK(revision>=0), watermark INTEGER NOT NULL CHECK(watermark>=0), digest INTEGER NOT NULL, counter INTEGER NOT NULL CHECK(counter>=0), active INTEGER NOT NULL CHECK(active=0 OR active=counter));'
READ='SELECT revision,watermark,digest,counter,active FROM anchor WHERE singleton=1'
PUB='UPDATE anchor SET revision=?,watermark=?,digest=? WHERE singleton=1 AND active=0 AND revision=? AND watermark<=?'
BEGIN='UPDATE anchor SET counter=counter+1,active=counter+1 WHERE singleton=1 AND active=0 AND counter<? AND revision=? AND watermark=? AND digest=?'
END='UPDATE anchor SET active=0 WHERE singleton=1 AND active=? AND active>0'
INITIAL=(0,0,0,0,0)
def connect(path=':memory:'):
    db=sqlite3.connect(path,isolation_level=None,timeout=5);db.execute('PRAGMA synchronous=FULL');return db
def init(db,s=INITIAL):
    db.execute(SCHEMA);db.execute('INSERT INTO anchor VALUES(1,?,?,?,?,?)',s)
def apply(db,a,mut=None,persist=True):
    db.execute('BEGIN IMMEDIATE');kind,*v=a;s=db.execute(READ).fetchone();r,h,d,c,l=s;ok=False
    if kind=='pub':
        exp,nh,nd,auth=v
        if auth and 0<=exp<MAX and nh>=0 and nh<=MAX:
            sql=PUB.replace('active=0 AND ','') if mut=='publish_locked' else PUB
            ok=db.execute(sql,(exp+1,nh,nd,exp,nh)).rowcount==1
    elif kind=='begin':
        nr,nh,nd,auth=v
        if auth:
            sql=BEGIN.replace(' AND digest=?','') if mut=='ignore_digest' else BEGIN
            args=(MAX,nr,nh) if mut=='ignore_digest' else (MAX,nr,nh,nd)
            ok=db.execute(sql,args).rowcount==1
    else:
        token,auth,quiescent=v
        if auth and (quiescent or mut=='no_quiescence'):
            sql=END.replace('active=? AND ','') if mut=='stale_release' else END
            ok=db.execute(sql,() if mut=='stale_release' else (token,)).rowcount==1
    if persist and ok:db.commit()
    else:db.rollback()
    return ok,db.execute(READ).fetchone()
def model(s,a):
    r,h,d,c,l=s;k,*v=a
    if k=='pub':
        e,nh,nd,auth=v
        if auth and not l and e==r and r<MAX and h<=nh<=MAX:return True,(r+1,nh,nd,c,l)
    elif k=='begin':
        nr,nh,nd,auth=v
        if auth and not l and c<MAX and (nr,nh,nd)==(r,h,d):return True,(r,h,d,c+1,c+1)
    else:
        token,auth,q=v
        if auth and q and l and token==l:return True,(r,h,d,c,0)
    return False,s
def actions(s):
    r,h,d,c,l=s
    for e,nh,nd,auth in itertools.product({max(0,r-1),r,min(MAX,r+1)},range(MAX+1),range(2),(False,True)):yield ('pub',e,nh,nd,auth)
    for nr,nh,nd,auth in itertools.product({max(0,r-1),r,min(MAX,r+1)},{max(0,h-1),h,min(MAX,h+1)},range(2),(False,True)):yield ('begin',nr,nh,nd,auth)
    for token,auth,q in itertools.product(range(MAX+1),(False,True),(False,True)):yield ('end',token,auth,q)
def verify():
    seen={INITIAL};queue=collections.deque([INITIAL]);checks=0;mutants=dict.fromkeys(('publish_locked','ignore_digest','no_quiescence','stale_release'),0)
    db=connect();init(db)
    while queue:
        s=queue.popleft()
        for a in actions(s):
            want=model(s,a)
            for m in (None,*mutants):
                db.execute('UPDATE anchor SET revision=?,watermark=?,digest=?,counter=?,active=?',s)
                got=apply(db,a,m)
                if m is None:assert got==want,(s,a,got,want);checks+=1
                else:mutants[m]+=got!=want
            _,n=want
            if n not in seen:seen.add(n);queue.append(n)
    db.close();assert all(mutants.values());print(json.dumps(dict(states=len(seen),comparisons=checks,mutants=mutants)))
    with tempfile.TemporaryDirectory() as root:
        races=crashes=0
        for mode in ('DELETE','WAL'):
            for i in range(32):
                p=f'{root}/{mode}-{i}.db';db=connect(p);assert db.execute('PRAGMA journal_mode='+mode).fetchone()[0].upper()==mode;init(db);db.close()
                bar=threading.Barrier(2);out=[];errs=[]
                def worker(a):
                    try:
                        conn=connect(p);bar.wait(5);out.append((a,apply(conn,a)[0]));conn.close()
                    except BaseException as e:errs.append(e)
                ts=[threading.Thread(target=worker,args=(a,)) for a in [('pub',0,0,1,True),('begin',0,0,0,True)]]
                for t in ts:t.start()
                for t in ts:t.join(10)
                assert not errs and len(out)==2 and sum(ok for a,ok in out)==1,out
                db=connect(p);s=db.execute(READ).fetchone();assert s in ((1,0,1,0,0),(0,0,0,1,1));db.close();races+=1
            for a,start in [(('begin',0,0,0,True),INITIAL),(('end',1,True,True),(0,0,0,1,1))]:
                for commit in (False,True):
                    p=f'{root}/{mode}-{a[0]}-{commit}.db';db=connect(p);db.execute('PRAGMA journal_mode='+mode);init(db,start);db.close()
                    pid=os.fork()
                    if pid==0:
                        db=connect(p);db.execute('BEGIN IMMEDIATE')
                        if a[0]=='begin':assert db.execute(BEGIN,(MAX,0,0,0)).rowcount==1
                        else:assert db.execute(END,(1,)).rowcount==1
                        if commit:db.commit()
                        os._exit(73)
                    _,status=os.waitpid(pid,0);assert os.waitstatus_to_exitcode(status)==73
                    db=connect(p);assert db.execute(READ).fetchone()==(model(start,a)[1] if commit else start);assert db.execute('PRAGMA integrity_check').fetchone()==('ok',);db.close();crashes+=1
        print(json.dumps(dict(races=races,crashes=crashes)))
if __name__=='__main__':verify()
