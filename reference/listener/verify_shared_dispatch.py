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
if __name__=="__main__":main()
