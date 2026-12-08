"""Bounded destination SQL refinement and transaction tests, not Rust execution."""
import sqlite3,itertools,hashlib,hmac,struct,os,tempfile,threading,re
from pathlib import Path
src=Path(__file__).with_name("destination.rs").read_text()
def extract(prefix):
    m=re.findall(r'"('+re.escape(prefix)+r'[^"]*)"',src)
    assert len(m)==1,(prefix,m)
    return m[0]
SCHEMA="CREATE TABLE accepted_v2(id TEXT NOT NULL,epoch INTEGER NOT NULL CHECK(epoch>0),fence INTEGER NOT NULL CHECK(fence>0),payload BLOB NOT NULL,committed INTEGER NOT NULL DEFAULT 1 CHECK(committed IN (0,1)),PRIMARY KEY(id,epoch));"
USAGE=extract("SELECT count(*),coalesce(sum(length(CAST(id AS BLOB))+length(payload)+16),0) FROM accepted_v2")
LOOKUP=extract("SELECT fence,payload=?")
UPDATE=extract("UPDATE accepted_v2 SET fence=")
INSERT=extract("INSERT INTO accepted_v2(id")
KEY=bytes(range(32));SRC=b"S"*32;DEST=b"D"*32
def tag(domain,k,e,f,p):
    b=k.encode()
    return hmac.digest(KEY,domain+b"\0"+SRC+DEST+struct.pack(">Q",len(b))+b+struct.pack(">qq",e,f)+hashlib.sha256(p).digest(),"sha256")
def accept(db,k,e,f,p,a,cap,bc,mut=None):
    charge=len(k.encode())+len(p)+16
    if e<=0 or f<=0 or charge>bc or (mut!="auth" and not hmac.compare_digest(a,tag(b"atto.listener.dlq.delivery.v1",k,e,f,p))):return False
    old=db.execute(LOOKUP,(p,k,e)).fetchone()
    if old:
        if (not old[1] and mut!="payload") or (f<old[0] and mut!="fence"):return False
        if f>old[0]:assert db.execute(UPDATE,(f,k,e,f)).rowcount==1
    else:
        r,b=db.execute(USAGE).fetchone()
        if (r>=cap and mut!="count") or (b>bc-charge and mut!="bytes"):return False
        db.execute(INSERT,(k,e,f,p,True))
    return True
def model(rows,k,e,f,p,auth,cap,bc):
    out=dict(rows);charge=len(k.encode())+len(p)+16
    if e<=0 or f<=0 or charge>bc or not auth:return False,out
    ident=(k,e)
    if ident in out:
        old,q=out[ident]
        if q!=p or f<old:return False,out
    elif len(out)>=cap or sum(len(x[0].encode())+len(q)+16 for x,(_,q) in out.items())+charge>bc:return False,out
    out[ident]=(f,p);return True,out
def check():
    db=sqlite3.connect(":memory:");db.execute(SCHEMA)
    mutants=dict.fromkeys(("auth","payload","fence","count","bytes"),0);total=0
    keys=["a","é\0😀"];payloads=[b"",b"x",b"yy"];states=[None]+list(itertools.product((1,2),payloads))
    for a,b in itertools.product(states,repeat=2):
        rows={k:v for k,v in zip(((keys[0],8),(keys[1],8)),(a,b)) if v is not None}
        for k,e,f,p,auth,cap,bc in itertools.product(keys,(8,9),(1,2,3),payloads,(False,True),(1,2),(20,40,60)):
            if len(rows)>cap or sum(len(x[0].encode())+len(v[1])+16 for x,v in rows.items())>bc:continue
            wanted=model(rows,k,e,f,p,auth,cap,bc)
            a_tag=tag(b"atto.listener.dlq.delivery.v1" if auth else b"atto.listener.dlq.receipt.v1",k,e,f,p)
            def actual(m=None):
                db.execute("DELETE FROM accepted_v2");db.executemany(INSERT,[(x,y,z,q,True) for (x,y),(z,q) in rows.items()])
                ok=accept(db,k,e,f,p,a_tag,cap,bc,m)
                return ok,{(x,y):(z,q) for x,y,z,q in db.execute("SELECT id,epoch,fence,payload FROM accepted_v2")}
            assert actual()==wanted,(rows,k,e,f,p,auth,cap,bc)
            total+=1
            for m in mutants:mutants[m]+=actual(m)!=wanted
    assert all(mutants.values()),mutants
    print("comparisons",total,"mutants",mutants)
def setup(path,mode):
    db=sqlite3.connect(path,isolation_level=None);db.execute("PRAGMA journal_mode="+mode);db.execute(SCHEMA);db.close()
def txn(db,k,f,p,cap,bc):
    return accept(db,k,8,f,p,tag(b"atto.listener.dlq.delivery.v1",k,8,f,p),cap,bc)
def transactional():
    with tempfile.TemporaryDirectory() as tmp:
        for mode,phase,commit in itertools.product(("DELETE","WAL"),("insert","advance"),(False,True)):
            path=os.path.join(tmp,f"{mode}-{phase}-{commit}");setup(path,mode)
            if phase=="advance":
                db=sqlite3.connect(path,isolation_level=None);db.execute("BEGIN IMMEDIATE");assert txn(db,"a",1,b"x",1,20);db.commit();db.close()
            pid=os.fork()
            if pid==0:
                db=sqlite3.connect(path,isolation_level=None);db.execute("PRAGMA synchronous=FULL");db.execute("BEGIN IMMEDIATE");assert txn(db,"a",2,b"x",1,20)
                if commit:db.commit()
                os._exit(73)
            _,status=os.waitpid(pid,0);assert os.waitstatus_to_exitcode(status)==73
            db=sqlite3.connect(path);want=[(2,)] if commit else [(1,)] if phase=="advance" else []
            assert db.execute("SELECT fence FROM accepted_v2").fetchall()==want
            assert db.execute("PRAGMA integrity_check").fetchone()==("ok",);db.close()
            print("crash PASS",mode,phase,commit)
        for mode,scenario in itertools.product(("DELETE","WAL"),("duplicate","conflict","count","bytes")):
            path=os.path.join(tmp,mode+scenario);setup(path,mode);bar=threading.Barrier(2);results=[];errors=[]
            args=[("a",b"x"),("a",b"x")] if scenario=="duplicate" else [("a",b"x"),("a",b"y")] if scenario=="conflict" else [("a",b"x"),("b",b"x")]
            cap,bc=(2,20) if scenario=="bytes" else (1,40)
            def worker(k,p):
                try:
                    db=sqlite3.connect(path,isolation_level=None,timeout=5);bar.wait(5);db.execute("BEGIN IMMEDIATE");ok=txn(db,k,1,p,cap,bc);db.commit();db.close();results.append(ok)
                except Exception as e:errors.append(e)
            th=[threading.Thread(target=worker,args=x) for x in args]
            for t in th:t.start()
            for t in th:t.join(10)
            assert not errors and len(results)==2 and sum(results)==(2 if scenario=="duplicate" else 1),(errors,results)
            db=sqlite3.connect(path);assert db.execute("SELECT count(*) FROM accepted_v2").fetchone()==(1,);assert db.execute("PRAGMA integrity_check").fetchone()==("ok",);db.close()
            print("race PASS",mode,scenario)
if __name__=="__main__":check();transactional()
