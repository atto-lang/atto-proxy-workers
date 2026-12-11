"""Bounded SQL recovery refinement; extracts actual Rust SQL."""
import itertools,re,sqlite3
from pathlib import Path
source=Path(__file__).with_name("delivery.rs").read_text()
def extract(prefix):
    found=re.findall(r'"('+re.escape(prefix)+r'[^"]*)"',source)
    assert len(found)==1,(prefix,found)
    return found[0]
SWEEP=extract("UPDATE inbox SET next_eligible=CASE")
GUARD=extract("SELECT EXISTS(SELECT 1 FROM inbox WHERE id=? AND done=0 AND deadline>0)")
MAX=2**63-1
def model(rows,now,limit):
    result=dict(rows)
    selected=sorted((d,k) for k,(e,d,n,z) in rows.items() if z==0 and e>0 and 0<d<=now)[:limit]
    for _,k in selected:
        e,d,n,z=rows[k]
        result[k]=(e,0,0 if e>=8 else min(MAX,d+1000*2**(e-1)),2 if e>=8 else 0)
    return result,len(selected)
def actual(db,rows,now,limit,query=SWEEP):
    db.execute("DELETE FROM inbox")
    db.executemany("INSERT INTO inbox VALUES(?,?,?,?,?)",((k,*v) for k,v in rows.items()))
    count=db.execute(query,(now,limit)).rowcount
    actual={k:(e,d,n,z) for k,e,d,n,z in db.execute("SELECT * FROM inbox")}
    for k,(e,d,n,z) in actual.items():
        assert bool(db.execute(GUARD,(k,)).fetchone()[0])==(z==0 and d>0)
    return actual,count
def main():
    db=sqlite3.connect(":memory:")
    db.execute("CREATE TABLE inbox(id TEXT PRIMARY KEY,epoch INTEGER,deadline INTEGER,next_eligible INTEGER,done INTEGER)")
    states=[(0,0,0,0),(1,1,0,0),(2,2,0,0),(7,2,0,0),(8,2,0,0),(9,2,0,0),(1,0,1001,0),(1,2,0,1),(8,0,0,2),(1,MAX,0,0)]
    checks=0
    controls=dict.fromkeys(("unbounded","early","wrong_order"),0)
    mutants={"unbounded":SWEEP.replace("LIMIT ?","LIMIT (256+?)"),"early":SWEEP.replace("deadline<=?","deadline<=?+1"),"wrong_order":SWEEP.replace("ORDER BY deadline,id","ORDER BY deadline DESC,id DESC")}
    for values in itertools.product(states,repeat=3):
        rows=dict(zip("abc",values))
        for now,limit in itertools.product((0,1,2,MAX),(1,2,3)):
            expected=model(rows,now,limit)
            assert actual(db,rows,now,limit)==expected,(rows,now,limit)
            assert actual(db,expected[0],now,limit)==model(expected[0],now,limit)
            checks+=2
            for name,query in mutants.items():
                if actual(db,rows,now,limit,query)!=expected:controls[name]+=1
    assert all(controls.values()),controls
    print(f"{checks} SQL/model comparisons; negative controls {controls}")
if __name__=="__main__":main()
