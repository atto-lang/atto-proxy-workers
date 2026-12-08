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
if __name__=="__main__":main()
