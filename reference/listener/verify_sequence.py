"""Bounded SQL sequence high-water predicate check, not Rust execution."""
import itertools,re,sqlite3
from pathlib import Path
src=Path(__file__).with_name("delivery.rs").read_text()
q=re.findall(r'"(UPDATE sequence_policy SET high=[^"]*)"',src)
assert len(q)==1
q=q[0];M=2**63-1
db=sqlite3.connect(":memory:")
db.execute("CREATE TABLE sequence_policy(singleton INTEGER PRIMARY KEY,enabled INTEGER,high INTEGER)")
checks=0;mut=0
for enabled,high,arg in itertools.product((0,1),(0,1,2,M-1,M),(0,1,2,M-1,M)):
    if not enabled and high:continue
    expected=bool(enabled and high<M and arg==high)
    def run(sql):
        db.execute("DELETE FROM sequence_policy")
        db.execute("INSERT INTO sequence_policy VALUES(1,?,?)",(enabled,high))
        ok=db.execute(sql,(arg,)).rowcount==1
        return ok,db.execute("SELECT high FROM sequence_policy").fetchone()[0]
    wanted=expected,high+int(expected)
    assert run(q)==wanted
    mut+=run(q.replace("AND high=?","AND ?>=0"))!=wanted
    checks+=1
assert mut>0
print("sequence predicate comparisons",checks,"mutant divergences",mut)
