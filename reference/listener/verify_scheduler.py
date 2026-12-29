"""Check actual scheduler selection and reservation SQL against independent ordering."""
import itertools,re,sqlite3
from pathlib import Path
src=Path(__file__).with_name("delivery.rs").read_text()
def extract(prefix):
    m=re.findall(r'"('+re.escape(prefix)+r'[^"]*)"',src)
    assert len(m)==1,(prefix,m)
    return m[0]
select=extract("SELECT id,done FROM inbox WHERE")
reserve=extract("UPDATE dispatch_scheduler SET reserved_id=")
consume=extract("UPDATE dispatch_scheduler SET cursor=")
read=extract("SELECT reserved_id,reserved_kind FROM dispatch_scheduler")
def main():
    db=sqlite3.connect(":memory:")
    db.executescript("CREATE TABLE inbox(id TEXT PRIMARY KEY,done INTEGER,deadline INTEGER,next_eligible INTEGER,epoch INTEGER,dlq_deadline INTEGER,dlq_fence INTEGER); CREATE TABLE dispatch_scheduler(singleton INTEGER PRIMARY KEY,cursor TEXT,reserved_id TEXT,reserved_kind INTEGER); INSERT INTO dispatch_scheduler VALUES(1,'',NULL,NULL);")
    states=[(0,0,0,0,0,0),(0,1,0,1,0,0),(0,0,2,1,0,0),(0,0,0,8,0,0),(2,0,0,8,0,0),(2,0,0,8,2,1),(2,0,0,8,0,2**63-1),(1,0,0,1,0,0),(3,0,0,8,0,1)]
    checks=0;mutants=[0,0,0]
    for values in itertools.product(states,repeat=3):
        db.execute("DELETE FROM inbox")
        db.executemany("INSERT INTO inbox VALUES(?,?,?,?,?,?,?)",[(k,*v) for k,v in zip("abc",values)])
        for now,cursor in itertools.product((0,1,2),("","a","b","c")):
            eligible=[(k,z) for k,(z,d,n,e,ld,f) in zip("abc",values) if (z==0 and d==0 and n<=now and e<8) or (z==2 and ld<=now and f<2**63-1)]
            expected=min(eligible,key=lambda p:(p[0]<=cursor,p[0]),default=None)
            got=db.execute(select,(now,now,cursor)).fetchone()
            assert got==expected
            mutants[0]+=int(db.execute(select.replace("id>?","id<?"),(now,now,cursor)).fetchone()!=expected)
            mutants[1]+=int(db.execute(select.replace("deadline=0","deadline<=0 OR deadline>0"),(now,now,cursor)).fetchone()!=expected)
            db.execute("UPDATE dispatch_scheduler SET cursor=?,reserved_id=NULL,reserved_kind=NULL",(cursor,))
            if got:
                assert db.execute(reserve,got).rowcount==1
                assert db.execute(reserve,("other",0)).rowcount==0
                assert db.execute(read).fetchone()==got
                assert db.execute(consume,(got[0],got[0],2 if got[1]==0 else 0)).rowcount==0
                mutants[2]+=int(db.execute(consume.replace(" AND reserved_kind=?"," AND ?>=0"),(got[0],got[0],2 if got[1]==0 else 0)).rowcount==1)
                db.execute("UPDATE dispatch_scheduler SET cursor=?,reserved_id=?,reserved_kind=?",(cursor,*got))
                assert db.execute(consume,(got[0],*got)).rowcount==1
                assert db.execute(read).fetchone()==(None,None)
            checks+=1
    assert all(mutants),mutants
    print(f"{checks} scheduler comparisons; mutant divergences {mutants}")
def transactional_checks():
    import os,tempfile,threading
    claim=extract("UPDATE inbox SET epoch")
    def init(path,mode):
        db=sqlite3.connect(path,isolation_level=None)
        db.execute("PRAGMA journal_mode="+mode)
        db.executescript("CREATE TABLE inbox(id TEXT PRIMARY KEY,done INTEGER,deadline INTEGER,next_eligible INTEGER,epoch INTEGER,dlq_deadline INTEGER,dlq_fence INTEGER,payload BLOB); INSERT INTO inbox VALUES('a',0,0,0,0,0,0,X'78'),('b',0,0,0,0,0,0,X'79'); CREATE TABLE dispatch_scheduler(singleton INTEGER PRIMARY KEY,cursor TEXT,reserved_id TEXT,reserved_kind INTEGER); INSERT INTO dispatch_scheduler VALUES(1,'',NULL,NULL);")
        db.close()
    with tempfile.TemporaryDirectory() as tmp:
        for mode,phase,committed in itertools.product(("DELETE","WAL"),("reserve","consume"),(False,True)):
            path=str(Path(tmp)/f"{mode}-{phase}-{committed}.db")
            init(path,mode)
            pid=os.fork()
            if pid==0:
                db=sqlite3.connect(path,isolation_level=None)
                db.execute("PRAGMA synchronous=FULL")
                db.execute("BEGIN IMMEDIATE")
                assert db.execute(reserve,("a",0)).rowcount==1
                if phase=="consume":
                    assert db.execute(claim,(5,"a",0,0)).fetchone()==(1,b"x")
                    assert db.execute(consume,("a","a",0)).rowcount==1
                if committed: db.execute("COMMIT")
                os._exit(73)
            _,status=os.waitpid(pid,0)
            assert os.waitstatus_to_exitcode(status)==73
            db=sqlite3.connect(path)
            state=db.execute("SELECT cursor,reserved_id,reserved_kind FROM dispatch_scheduler").fetchone()
            row=db.execute("SELECT epoch,deadline FROM inbox WHERE id='a'").fetchone()
            assert state==(("a",None,None) if committed and phase=="consume" else ("","a",0) if committed else ("",None,None))
            assert row==((1,5) if committed and phase=="consume" else (0,0))
            assert db.execute("PRAGMA integrity_check").fetchone()==("ok",)
            db.close()
            print("PASS",mode,phase,committed)
        for mode in ("DELETE","WAL"):
            path=str(Path(tmp)/f"{mode}-race.db")
            init(path,mode)
            gate=threading.Barrier(4)
            results=[];errors=[]
            def worker():
                try:
                    db=sqlite3.connect(path,isolation_level=None,timeout=5)
                    gate.wait(5)
                    db.execute("BEGIN IMMEDIATE")
                    pair=db.execute(read).fetchone()
                    if pair[0] is None:
                        cursor=db.execute("SELECT cursor FROM dispatch_scheduler").fetchone()[0]
                        pair=db.execute(select,(0,0,cursor)).fetchone()
                        if pair: assert db.execute(reserve,pair).rowcount==1
                    ok=False
                    if pair and db.execute("SELECT count(*) FROM inbox WHERE done=0 AND deadline>0").fetchone()[0]<1:
                        assert db.execute(claim,(5,pair[0],0,0)).fetchone()
                        assert db.execute(consume,(pair[0],*pair)).rowcount==1
                        ok=True
                    db.execute("COMMIT")
                    db.close()
                    results.append(ok)
                except Exception as e:
                    errors.append(e)
            workers=[threading.Thread(target=worker,daemon=True) for _ in range(4)]
            for t in workers:t.start()
            for t in workers:t.join(10)
            assert not errors and len(results)==4 and sum(results)==1,(errors,results)
            db=sqlite3.connect(path)
            assert db.execute(read).fetchone()==("b",0)
            assert db.execute("SELECT cursor FROM dispatch_scheduler").fetchone()==("a",)
            assert db.execute("PRAGMA integrity_check").fetchone()==("ok",)
            db.close()
            print("PASS four competing schedulers",mode)
if __name__=="__main__":
    main()
    transactional_checks()
