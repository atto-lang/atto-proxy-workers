"""Bounded differential checks of actual retry SQL, not Rust bindings."""
import sqlite3,itertools,re
from pathlib import Path
source=Path(__file__).with_name("delivery.rs").read_text()
def extract(prefix):
    found=re.findall(r'"('+re.escape(prefix)+r'[^"]*)"',source)
    assert len(found)==1,(prefix,found)
    return found[0]
CLAIM=extract("UPDATE inbox SET epoch")
FAIL=extract("UPDATE inbox SET deadline=0,next_eligible")
EXPIRE=extract("UPDATE inbox SET done=2,deadline")
CONFIRM=extract("UPDATE inbox SET done=3 WHERE")
COMPLETE=extract("UPDATE inbox SET done=1")
RENEW=extract("UPDATE inbox SET deadline=?")
OBSERVE=extract("UPDATE coordinator_clock SET tick=? WHERE")
def model(s,op):
    e,d,n,z,c=s
    kind,now,token,arg=op
    if kind=="confirm":
        return ((e,d,n,3,c),True) if token>0 and token==e and z==2 else (s,False)
    if now<c or (kind in ("fail","complete","renew") and token<=0):
        return s,False
    c=now
    ok=False
    if kind=="claim" and z==0 and d<=now and n<=now and e<8:
        e,d,ok=e+1,now+arg,True
    elif kind=="fail" and z==0 and e==token and d>now:
        d,n,z,ok=0,now+arg,2 if e>=8 else 0,True
    elif kind=="expire" and z==0 and e>=8 and d<=now:
        d,z,ok=0,2,True
    elif kind=="complete" and z==0 and e==token and d>now:
        z,ok=1,True
    elif kind=="renew" and z==0 and e==token and now<d<now+arg:
        d,ok=now+arg,True
    return (e,d,n,z,c),ok
def actual(db,s,op,mutant=None):
    db.execute("UPDATE inbox SET epoch=?,deadline=?,next_eligible=?,done=?",s[:4])
    db.execute("UPDATE coordinator_clock SET tick=?",(s[4],))
    kind,now,token,arg=op
    ok=False
    if kind=="confirm":
        if token>0: ok=db.execute(CONFIRM,("q",token)).rowcount==1
    elif (kind not in ("fail","complete","renew") or token>0) and db.execute(OBSERVE,(now,now)).rowcount:
        if kind=="claim":
            sql=CLAIM.replace(" AND next_eligible<=?"," AND ? >= 0") if mutant=="early" else CLAIM
            if mutant=="cap": sql=sql.replace("epoch<8","epoch<9")
            ok=db.execute(sql,(now+arg,"q",now,now)).fetchone() is not None
        elif kind=="fail":
            sql=FAIL.replace(" AND epoch=?"," AND ?>0") if mutant=="stale" else FAIL
            ok=db.execute(sql,(now+arg,"q",token,now)).rowcount==1
        elif kind=="expire": ok=db.execute(EXPIRE,("q",now)).rowcount==1
        elif kind=="complete": ok=db.execute(COMPLETE,("q",token,now)).rowcount==1
        else: ok=db.execute(RENEW,(now+arg,"q",token,now,now+arg)).rowcount==1
    state=db.execute("SELECT epoch,deadline,next_eligible,done FROM inbox").fetchone()+db.execute("SELECT tick FROM coordinator_clock").fetchone()
    return state,ok
def main():
    db=sqlite3.connect(":memory:")
    db.executescript("CREATE TABLE inbox(id TEXT PRIMARY KEY,payload BLOB,epoch INTEGER,deadline INTEGER,next_eligible INTEGER,done INTEGER); INSERT INTO inbox VALUES('q',X'78',0,0,0,0); CREATE TABLE coordinator_clock(singleton INTEGER PRIMARY KEY,tick INTEGER); INSERT INTO coordinator_clock VALUES(1,0);")
    # Seed near exhaustion separately, then explore each reachable bounded state.
    frontier={(0,0,0,0,0),(7,0,0,0,0)}
    seen=set(frontier)
    checks=0
    controls={m:0 for m in ("early","cap","stale")}
    ops=list(itertools.product(("claim","fail","expire","complete","renew","confirm"),range(4), (0,1,7,8,9),(1,2)))
    for _ in range(5):
        nxt=set()
        for s,op in itertools.product(frontier,ops):
            expected=model(s,op)
            assert actual(db,s,op)==expected,(s,op,expected)
            checks+=1
            for mutant in controls:
                if actual(db,s,op,mutant)!=expected: controls[mutant]+=1
            if expected[0] not in seen: nxt.add(expected[0])
        seen|=nxt
        frontier=nxt
    assert all(controls.values()),controls
    print(f"{checks} transitions; {len(seen)} states; mutants {controls}")
def crash_checks():
    import os,tempfile
    with tempfile.TemporaryDirectory() as tmp:
        for journal,operation,commit in itertools.product(("DELETE","WAL"),("fail","confirm"),(False,True)):
            path=str(Path(tmp)/f"{journal}-{operation}-{commit}.db")
            db=sqlite3.connect(path,isolation_level=None)
            db.execute("PRAGMA journal_mode="+journal)
            db.executescript("CREATE TABLE inbox(id TEXT PRIMARY KEY,payload BLOB,epoch INTEGER,deadline INTEGER,next_eligible INTEGER,done INTEGER); INSERT INTO inbox VALUES('q',X'78',0,0,0,0); CREATE TABLE coordinator_clock(singleton INTEGER PRIMARY KEY,tick INTEGER); INSERT INTO coordinator_clock VALUES(1,0);")
            initial=(8,10,0,0) if operation=="fail" else (8,0,5,2)
            db.execute("UPDATE inbox SET epoch=?,deadline=?,next_eligible=?,done=?",initial)
            db.close()
            pid=os.fork()
            if pid==0:
                child=sqlite3.connect(path,isolation_level=None)
                child.execute("PRAGMA synchronous=FULL")
                child.execute("BEGIN IMMEDIATE")
                if operation=="fail":
                    assert child.execute(OBSERVE,(1,1)).rowcount==1
                    assert child.execute(FAIL,(6,"q",8,1)).rowcount==1
                else:
                    assert child.execute(CONFIRM,("q",8)).rowcount==1
                if commit: child.execute("COMMIT")
                os._exit(73)
            _,status=os.waitpid(pid,0)
            assert os.waitstatus_to_exitcode(status)==73
            db=sqlite3.connect(path)
            expected=((8,0,6,2) if operation=="fail" else (8,0,5,3)) if commit else initial
            assert db.execute("SELECT epoch,deadline,next_eligible,done FROM inbox").fetchone()==expected
            assert db.execute("SELECT tick FROM coordinator_clock").fetchone()==(int(commit and operation=="fail"),)
            assert db.execute("PRAGMA integrity_check").fetchone()==("ok",)
            db.close()
            print("PASS",journal,operation,commit)
if __name__=="__main__":
    main()
    crash_checks()
