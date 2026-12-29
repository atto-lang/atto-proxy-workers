"""Compare shared dispatch SQL accounting to a Python model (not Rust execution)."""
import itertools,re,sqlite3
from pathlib import Path
source=Path(__file__).with_name("delivery.rs").read_text()
def extract(prefix):
    m=re.findall(r'"('+re.escape(prefix)+r'[^"]*)"',source)
    assert len(m)==1,(prefix,m)
    return m[0]
normal=extract("SELECT count(*) FROM inbox WHERE done=0 AND deadline>")
dlq=extract("SELECT count(*) FROM inbox WHERE done=2 AND dlq_deadline>")
usage=extract("SELECT coalesce(sum(length(payload)),0) FROM inbox")
payload=extract("SELECT length(payload) FROM inbox WHERE id=")
def main():
    db=sqlite3.connect(":memory:")
    db.execute("CREATE TABLE inbox(id TEXT PRIMARY KEY,done INTEGER,deadline INTEGER,dlq_deadline INTEGER,payload BLOB)")
    states=[(z,d,l,n) for z,d,l,n in itertools.product(range(4),(0,2),(0,2),(0,1,3))]
    checks=0;controls=[0,0,0]
    for a,b in itertools.product(states,repeat=2):
        db.execute("DELETE FROM inbox")
        for k,(z,d,l,n) in zip(("a","b"),(a,b)):
            db.execute("INSERT INTO inbox VALUES(?,?,?,?,?)",(k,z,d,l,b"x"*n))
        for now in (0,2):
            rows=[x for x in (a,b) if (x[0]==0 and x[1]>now) or (x[0]==2 and x[2]>now)]
            c=db.execute(normal,(now,)).fetchone()[0];q=db.execute(dlq,(now,)).fetchone()[0]
            used=db.execute(usage,(now,now)).fetchone()[0]
            assert (c+q,used)==(len(rows),sum(x[3] for x in rows))
            for cap,bc,k in itertools.product((1,2),(1,3,5),("a","b")):
                n=db.execute(payload,(k,)).fetchone()[0]
                expected=len(rows)<cap and sum(x[3] for x in rows)+n<=bc
                assert (c+q<cap and n<=bc and used<=bc-n)==expected
                controls[0]+=int((c<cap and used+n<=bc)!=expected)
                controls[1]+=int((q<cap and used+n<=bc)!=expected)
                controls[2]+=int((c+q<cap)!=expected)
                checks+=1
    assert all(controls),controls
    print(f"{checks} comparisons; mutant divergences {controls}")
def transactional_checks():
    import os,tempfile,threading
    claim=extract("UPDATE inbox SET epoch")
    claim_dlq=extract("UPDATE inbox SET dlq_fence")
    def setup(path,mode,n):
        db=sqlite3.connect(path,isolation_level=None)
        db.execute("PRAGMA journal_mode="+mode)
        db.execute("CREATE TABLE inbox(id TEXT PRIMARY KEY,done INTEGER,deadline INTEGER,dlq_deadline INTEGER,payload BLOB,epoch INTEGER DEFAULT 0,next_eligible INTEGER DEFAULT 0,dlq_fence INTEGER DEFAULT 0)")
        db.executemany("INSERT INTO inbox(id,done,deadline,dlq_deadline,payload,epoch) VALUES(?,?,0,0,?,?)",[("a",0,b"x"*n,0),("b",2,b"x"*n,8)])
        db.close()
    def stats(db):
        return db.execute(normal,(0,)).fetchone()[0]+db.execute(dlq,(0,)).fetchone()[0],db.execute(usage,(0,0)).fetchone()[0]
    def issue(db,k):
        return db.execute(claim if k=="a" else claim_dlq,(5,k,0,0) if k=="a" else (5,k,0)).fetchone() is not None
    def verify(path,want):
        db=sqlite3.connect(path)
        assert stats(db)==want
        assert db.execute("PRAGMA integrity_check").fetchone()==("ok",)
        db.close()
    with tempfile.TemporaryDirectory() as tmp:
        # Fork before creating threads.
        for mode,k,commit in itertools.product(("DELETE","WAL"),("a","b"),(False,True)):
            path=str(Path(tmp)/f"{mode}-{k}-{commit}")
            setup(path,mode,3)
            pid=os.fork()
            if pid==0:
                db=sqlite3.connect(path,isolation_level=None)
                db.execute("PRAGMA synchronous=FULL")
                db.execute("BEGIN IMMEDIATE")
                assert issue(db,k)
                if commit: db.execute("COMMIT")
                os._exit(73)
            _,status=os.waitpid(pid,0)
            assert os.waitstatus_to_exitcode(status)==73
            verify(path,(int(commit),3*int(commit)))
            print("crash",mode,k,commit,"PASS")
        for mode,case in itertools.product(("DELETE","WAL"),("count","bytes","both-fit")):
            n,cap,bc={"count":(0,1,1),"bytes":(3,2,5),"both-fit":(2,2,4)}[case]
            path=str(Path(tmp)/f"{mode}-{case}")
            setup(path,mode,n)
            barrier=threading.Barrier(2)
            results=[]
            errors=[]
            def worker(k):
                try:
                    db=sqlite3.connect(path,isolation_level=None,timeout=5)
                    barrier.wait(timeout=5)
                    db.execute("BEGIN IMMEDIATE")
                    count,used=stats(db)
                    incoming=db.execute(payload,(k,)).fetchone()[0]
                    got=count<cap and incoming<=bc and used<=bc-incoming and issue(db,k)
                    db.execute("COMMIT")
                    db.close()
                    results.append(got)
                except Exception as err:
                    errors.append(err)
            workers=[threading.Thread(target=worker,args=(k,),daemon=True) for k in ("a","b")]
            for thread in workers: thread.start()
            for thread in workers: thread.join(10)
            assert not errors and len(results)==2,errors
            expected=2 if case=="both-fit" else 1
            assert sum(results)==expected
            verify(path,(expected,expected*n))
            print("race",mode,case,"PASS")

if __name__=="__main__":
    main()
    transactional_checks()
