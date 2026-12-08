"""Bounded differential check of combined normal/DLQ subscription accounting.
Extracts actual Rust SQL; does not execute the Rust host or transaction wrapper.
"""
import itertools, re, sqlite3
from pathlib import Path
src=Path(__file__).with_name("delivery.rs").read_text()
def extract(prefix):
    found=re.findall(r'"('+re.escape(prefix)+r'[^"]*)"',src)
    assert len(found)==1,(prefix,found)
    return found[0]
NORMAL=extract("SELECT count(*) FROM inbox WHERE done=0 AND deadline>")
DLQ=extract("SELECT count(*) FROM inbox WHERE done=2 AND dlq_deadline>")
BYTES=extract("SELECT coalesce(sum(length(payload)),0) FROM inbox")
SCOPE=extract("SELECT count(*) FROM inbox WHERE subscription=")
MIGRATION=extract("SELECT EXISTS(SELECT 1 FROM inbox WHERE (done=0 AND deadline>")
SCHEMA="CREATE TABLE inbox(id TEXT PRIMARY KEY,subscription INTEGER,done INTEGER,deadline INTEGER,dlq_deadline INTEGER,payload BLOB)"
def live(r,t):
    s,z,d,l,n=r
    return (z==0 and d>t) or (z==2 and l>t)
def verify():
    db=sqlite3.connect(":memory:")
    db.execute(SCHEMA)
    states=[(s,*r) for s,r in itertools.product((1,2),((0,0,0,0),(0,2,0,1),(2,0,0,1),(2,0,2,3),(1,2,0,1),(3,0,2,3)))]
    checks=migrations=0
    mutant=[0]*4
    for rows in itertools.product(states,repeat=3):
        db.execute("DELETE FROM inbox")
        db.executemany("INSERT INTO inbox VALUES(?,?,?,?,?,?)",[(str(i),s,z,d,l,b"x"*n) for i,(s,z,d,l,n) in enumerate(rows)])
        for t in (0,1,2):
            active=[r for r in rows if live(r,t)]
            for cap in (1,2,3):
                assert bool(db.execute(MIGRATION,(t,t,cap)).fetchone()[0])==any(sum(r[0]==s for r in active)>cap for s in (1,2))
                migrations+=1
            for k,r in enumerate(rows):
                n=db.execute(NORMAL,(t,)).fetchone()[0]
                q=db.execute(DLQ,(t,)).fetchone()[0]
                b=db.execute(BYTES,(t,t)).fetchone()[0]
                s=db.execute(SCOPE,(str(k),t,t)).fetchone()[0]
                scoped=[x for x in active if x[0]==r[0]]
                assert (n+q,b,s)==(len(active),sum(x[-1] for x in active),len(scoped))
                incoming=r[-1]
                for g,bc,sc in itertools.product((1,2,3),(1,3,6),(1,2)):
                    if sc>g: continue
                    want=len(active)<g and sum(x[-1] for x in active)+incoming<=bc and len(scoped)<sc
                    got=n+q<g and incoming<=bc and b<=bc-incoming and s<sc
                    assert got==want
                    variants=(n<g and b+incoming<=bc and s<sc,n+q<g and b+incoming<=bc and sum(x[1]==0 for x in scoped)<sc,n+q<g and s<sc,n+q<g and b+incoming<=bc)
                    for i,v in enumerate(variants): mutant[i]+=v!=want
                    checks+=1
    assert all(mutant)
    assert (checks,migrations)==(233280,15552)
    print("SHARED_SCOPE_PASS",checks,migrations,mutant)
if __name__=="__main__": verify()
