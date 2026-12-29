"""Exhaustive bounded acknowledgement SQL refinement. Not Rust execution."""
import itertools,re,sqlite3
from pathlib import Path
s=Path(__file__).with_name("delivery.rs").read_text()
q=re.findall(r'"(UPDATE sequence_policy SET acknowledged=[^"]*)"',s)
assert len(q)==1
q=q[0];M=2**63-1
db=sqlite3.connect(":memory:")
db.execute("CREATE TABLE sequence_policy(singleton INTEGER PRIMARY KEY,enabled INTEGER,retired INTEGER,acknowledged INTEGER)")
checks=0;mut=[0,0,0]
for en,r,a,n,auth in itertools.product((0,1),(0,1,2,M),(0,1,2,M),(0,1,2,M),(False,True)):
    if a>r or (not en and r):continue
    want=bool(en and auth and 0<n<=r),max(a,n) if en and auth and 0<n<=r else a
    def run(sql,mode=None):
        db.execute("DELETE FROM sequence_policy");db.execute("INSERT INTO sequence_policy VALUES(1,?,?,?)",(en,r,a))
        ok=False
        if en and (auth or mode=="auth") and n>0 and (n<=r or mode=="ceiling"):
            if n>a or mode=="regression":
                ok=db.execute(sql,(n,n,n)).rowcount==1
            else:ok=True
        return ok,db.execute("SELECT acknowledged FROM sequence_policy").fetchone()[0]
    assert run(q)==want
    mut[0]+=run(q,"auth")!=want
    mut[1]+=run(q.replace("retired>=?","?>=0"),"ceiling")!=want
    mut[2]+=run(q.replace("acknowledged<=?","?>=0"),"regression")!=want
    checks+=1
assert all(mut),mut
print("ack comparisons",checks,"mutants",mut)
