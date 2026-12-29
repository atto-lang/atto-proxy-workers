"""Bounded SQLite reference for the actual checkpoint gate SQL; not Rust execution."""
import itertools,re,sqlite3
from pathlib import Path
source=Path(__file__).with_name("checkpoint.rs").read_text()
def extract(prefix):
    matches=re.findall(r'"('+re.escape(prefix)+r'[^"]*)"',source)
    assert len(matches)==1,(prefix,matches)
    return matches[0]
SCHEMA=extract("CREATE TABLE IF NOT EXISTS checkpoint_open_gate")
EXISTS=extract("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='checkpoint_open_gate')")
READ=extract("SELECT required FROM checkpoint_open_gate")
UPDATE=extract("UPDATE checkpoint_open_gate SET required=")
INSERT=extract("INSERT INTO checkpoint_open_gate VALUES")
def state(db):
    if not db.execute(EXISTS).fetchone()[0]:return "absent"
    row=db.execute(READ).fetchone()
    return row[0] if row else "missing"
def attempt(db,evidence,mut=None):
    db.execute("BEGIN IMMEDIATE")
    exists=db.execute(EXISTS).fetchone()[0]
    db.execute(SCHEMA)
    if not exists:db.execute(INSERT)
    row=db.execute(READ).fetchone()
    if row is None and mut=="missing":db.execute(INSERT);row=(0,)
    ok=False
    if row:
        required=row[0]
        if evidence is None and (required==0 or mut=="bypass"):ok=True
        elif required in (0,1) and (evidence is True or (mut=="invalid" and evidence is False)):
            assert db.execute(UPDATE).rowcount==1
            ok=True
    if ok:db.commit()
    else:db.rollback()
    return ok,state(db)
def model(s,e):
    if s=="missing":return False,s
    if e is True:return True,1
    if e is None and s in ("absent",0):return True,0
    return False,s
checks=0;mutants=dict.fromkeys(("missing","bypass","invalid"),0)
for start,seq in itertools.product(("absent","missing",0,1),itertools.product((None,False,True),repeat=5)):
    def run(mut=None):
        db=sqlite3.connect(":memory:",isolation_level=None)
        if start!="absent":
            db.execute(SCHEMA)
            if start!="missing":db.execute("INSERT INTO checkpoint_open_gate VALUES(1,?)",(start,))
        out=[attempt(db,e,mut) for e in seq]
        db.close();return out
    s=start;want=[]
    for e in seq:
        ok,s=model(s,e);want.append((ok,s))
    assert run()==want
    checks+=len(seq)
    for m in mutants:mutants[m]+=sum(a!=b for a,b in zip(run(m),want))
assert all(mutants.values()),mutants
print("checkpoint open gate comparisons",checks,"mutants",mutants)
