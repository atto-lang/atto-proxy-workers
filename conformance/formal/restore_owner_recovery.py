"""Bounded SQLite restore token recovery reference; authenticated principal abstracted."""
import sqlite3,itertools,collections,tempfile,os,subprocess,sys,threading,json
MAX=3
SCHEMA="CREATE TABLE gate(c INTEGER NOT NULL CHECK(c>=0),active INTEGER NOT NULL CHECK(active IN (0,1)),owner INTEGER NOT NULL CHECK((active=0 AND owner=0) OR (active=1 AND owner>0)))"
READ="SELECT c,active,owner FROM gate"
BEGIN="UPDATE gate SET c=c+1,active=1,owner=? WHERE active=0 AND c=? AND c<?"
END="UPDATE gate SET active=0,owner=0 WHERE active=1 AND c=? AND owner=?"
RECOVER="SELECT c FROM gate WHERE active=1 AND c=? AND owner=?"
INIT=(0,0,0)
def connect(p=':memory:'):
    db=sqlite3.connect(p,isolation_level=None,timeout=5);db.execute('PRAGMA synchronous=FULL');return db
def init(db):
    db.execute(SCHEMA);db.execute('INSERT INTO gate VALUES(0,0,0)')
def apply(db,a,mut=None,persist=True):
    k,n,o,auth,valid=a;db.execute('BEGIN IMMEDIATE');result=0
    if auth and o>0:
        if k=='begin' and valid:
            sql=BEGIN if mut!='stale_begin' else BEGIN.replace(' AND c=?','')
            args=(o,n,MAX) if mut!='stale_begin' else (o,MAX)
            if db.execute(sql,args).rowcount==1:result=db.execute(READ).fetchone()[0]
        elif k=='recover':
            sql=RECOVER if mut!='wrong_owner' else RECOVER.replace(' AND owner=?','')
            args=(n,o) if mut!='wrong_owner' else (n,)
            row=db.execute(sql,args).fetchone();result=row[0] if row else 0
        elif k=='end' and (valid or mut=='no_quiescence'):
            sql=END if mut!='stale_end' else END.replace(' AND c=?','')
            args=(n,o) if mut!='stale_end' else (o,)
            if db.execute(sql,args).rowcount==1:result=1
    if persist:db.commit()
    else:db.rollback()
    return result,db.execute(READ).fetchone()
def model(s,a):
    c,l,p=s;k,n,o,auth,valid=a
    if auth and o>0:
        if k=='begin' and valid and not l and n==c and c<MAX:return c+1,(c+1,1,o)
        if k=='recover' and l and n==c and o==p:return c,s
        if k=='end' and valid and l and n==c and o==p:return 1,(c,0,0)
    return 0,s
def verify():
    actions=list(itertools.product(('begin','recover','end'),range(MAX+1),range(3),(False,True),(False,True)))
    mutants=dict.fromkeys(('stale_begin','wrong_owner','no_quiescence','stale_end'),0);seen={INIT};q=collections.deque([INIT]);db=connect();init(db);checks=0
    while q:
        s=q.popleft()
        for a in actions:
            want=model(s,a)
            for m in (None,*mutants):
                db.execute('UPDATE gate SET c=?,active=?,owner=?',s);got=apply(db,a,m)
                if m is None:assert got==want,(s,a,got,want);checks+=1
                else:mutants[m]+=got!=want
            if want[1] not in seen:seen.add(want[1]);q.append(want[1])
    db.close();assert all(mutants.values());print(json.dumps(dict(states=len(seen),comparisons=checks,mutants=mutants)))
    races=crashes=0
    with tempfile.TemporaryDirectory() as root:
        for mode in ('DELETE','WAL'):
            for i in range(32):
                p=f'{root}/{mode}-{i}.db';db=connect(p);assert db.execute('PRAGMA journal_mode='+mode).fetchone()[0].upper()==mode;init(db);db.close()
                bar=threading.Barrier(2);out=[];errs=[]
                def worker(o):
                    try:
                        conn=connect(p);bar.wait(5);out.append((o,apply(conn,('begin',0,o,True,True))[0]));conn.close()
                    except BaseException as e:errs.append(e)
                ts=[threading.Thread(target=worker,args=(o,)) for o in (1,2)]
                for t in ts:t.start()
                for t in ts:t.join(10)
                assert not errs and len(out)==2 and sum(v for _,v in out)==1
                owner=next(o for o,v in out if v==1);db=connect(p)
                assert apply(db,('recover',1,owner,True,True))[0]==1
                assert apply(db,('recover',1,3-owner,True,True))[0]==0
                assert apply(db,('end',1,owner,True,True))[0]==1
                assert apply(db,('begin',0,owner,True,True))[0]==0
                db.close();races+=1
            for kind,persist in itertools.product(('begin','end'),(0,1)):
                p=f'{root}/{mode}-{kind}-{persist}.db';db=connect(p);db.execute('PRAGMA journal_mode='+mode);init(db)
                if kind=='end':assert apply(db,('begin',0,1,True,True))[0]==1
                before=db.execute(READ).fetchone();db.close()
                r=subprocess.run([sys.executable,__file__,'child',p,kind,str(persist)]);assert r.returncode==73
                db=connect(p);a=(kind,0 if kind=='begin' else 1,1,True,True);want=model(before,a)[1] if persist else before
                assert db.execute(READ).fetchone()==want;assert db.execute('PRAGMA integrity_check').fetchone()==('ok',);db.close();crashes+=1
    print(json.dumps(dict(races=races,crashes=crashes)))
if __name__=='__main__':
    if len(sys.argv)>1:
        _,_,p,k,persist=sys.argv;db=connect(p);db.execute('BEGIN IMMEDIATE')
        assert (db.execute(BEGIN,(1,0,MAX)) if k=='begin' else db.execute(END,(1,1))).rowcount==1
        if int(persist):db.commit()
        os._exit(73)
    verify()
