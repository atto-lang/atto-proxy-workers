"""Extract and test the actual retirement-window SQL predicate; bounded refinement."""
import itertools,re,sqlite3
from pathlib import Path
source=Path(__file__).with_name("delivery.rs").read_text()
q=re.findall(r'"(SELECT \?-acknowledged<=256 FROM sequence_policy[^"]*)"',source)
assert len(q)==1
q=q[0];M=2**63-1
db=sqlite3.connect(":memory:")
db.execute("CREATE TABLE sequence_policy(singleton INTEGER PRIMARY KEY,enabled INTEGER,high INTEGER,retired INTEGER,acknowledged INTEGER)")
checks=0;mut=[0,0,0]
for a,r,h,n in itertools.product((0,1,255,256,257,M-257,M-256,M-1,M),repeat=4):
    if not 0<=a<=r<=h or not r<=n<=h or n-r>256:continue
    db.execute("DELETE FROM sequence_policy")
    db.execute("INSERT INTO sequence_policy VALUES(1,1,?,?,?)",(h,r,a))
    def run(sql):return n==r or bool(db.execute(sql,(n,)).fetchone()[0])
    want=n==r or n-a<=256
    assert run(q)==want
    for i,m in enumerate((q.replace("acknowledged","retired"),q.replace("<=256","<256"),q.replace("<=256","<=257"))):mut[i]+=run(m)!=want
    checks+=1
assert all(mut),mut
print("retirement window comparisons",checks,"mutants",mut)
