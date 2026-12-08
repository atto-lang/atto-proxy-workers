"""Bounded SQL refinement for independent DLQ fences; not Rust execution."""
import itertools,re,sqlite3
from pathlib import Path
src=Path(__file__).with_name("delivery.rs").read_text()
def sql(prefix):
    m=re.findall(r'"('+re.escape(prefix)+r'[^"]*)"',src)
    assert len(m)==1,(prefix,m)
    return m[0]
claim=sql("UPDATE inbox SET dlq_fence")
confirm=sql("UPDATE inbox SET done=3,dlq_deadline")
MAX=2**63-1
def main():
    db=sqlite3.connect(":memory:")
    db.execute("CREATE TABLE inbox(id TEXT PRIMARY KEY,epoch INTEGER,done INTEGER,dlq_fence INTEGER,dlq_deadline INTEGER,payload BLOB)")
    states=list(itertools.product((0,1,2,3),(0,1,MAX),(0,1,2,MAX)))
    checks=0;mutants=[0,0,0]
    for z,f,d in states:
        for now,epoch,token in itertools.product((0,1,2),(7,8),(1,2,MAX)):
            for op in ("claim","confirm"):
                expected=(z==2 and d<=now and f<MAX) if op=="claim" else (z==2 and d>now and epoch==8 and f==token)
                def actual(q):
                    db.execute("DELETE FROM inbox")
                    db.execute("INSERT INTO inbox VALUES('q',8,?,?,?,X'78')",(z,f,d))
                    result=db.execute(q,(now+1,"q",now) if op=="claim" else ("q",epoch,token,now))
                    ok=result.fetchone() is not None if op=="claim" else result.rowcount==1
                    state=db.execute("SELECT done,dlq_fence,dlq_deadline FROM inbox").fetchone()
                    return ok,state
                wanted=(expected,(z,f+1,now+1) if expected and op=="claim" else (3,f,0) if expected else (z,f,d))
                assert actual(claim if op=="claim" else confirm)==wanted
                checks+=1
                if op=="claim":
                    if actual(claim.replace("dlq_deadline<=?","?>=0"))!=wanted:mutants[0]+=1
                else:
                    if actual(confirm.replace("dlq_fence=?","?>0"))!=wanted:mutants[1]+=1
                    if actual(confirm.replace("dlq_deadline>?","dlq_deadline<=?"))!=wanted:mutants[2]+=1
    assert all(mutants),mutants
    print(f"{checks} SQL predicate comparisons; mutant divergences {mutants}")
if __name__=="__main__":main()
