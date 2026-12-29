"""Source-free SQLite gate roster verification; no Rust execution claim."""
import itertools, sqlite3, json
READ="SELECT g.required FROM checkpoint_open_gate AS g WHERE g.singleton=1 AND typeof(g.singleton)='integer' AND typeof(g.required)='integer' AND g.required IN (0,1) AND (SELECT COUNT(*) FROM checkpoint_open_gate)=1"
LEGACY="SELECT g.required FROM checkpoint_open_gate AS g WHERE g.singleton=1"
ACTIVATE="UPDATE checkpoint_open_gate SET required=1 WHERE singleton=1 AND required IN (0,1)"

def oracle(rows, mode):
    if len(rows)!=1: return False
    a,b=rows[0]
    if type(a) is not int or a!=1 or type(b) is not int or b not in (0,1): return False
    return mode=='activate' or b==int(mode=='checked')

def observed(db, rows, mode, query):
    db.execute('DELETE FROM checkpoint_open_gate')
    db.executemany('INSERT INTO checkpoint_open_gate VALUES (?,?)', rows)
    db.execute('BEGIN IMMEDIATE')
    row=db.execute(query).fetchone()
    ok=row is not None and (mode=='activate' or row[0]==int(mode=='checked'))
    if ok and mode=='activate': ok=db.execute(ACTIVATE).rowcount==1
    if ok: db.commit()
    else: db.rollback()
    actual=db.execute('SELECT singleton, required FROM checkpoint_open_gate ORDER BY rowid').fetchall()
    expected=[(1,1)] if ok and mode=='activate' else rows
    # In the intentionally unconstrained malformed table, old code could update
    # only one row of an invalid roster. Record rather than assert mutant behavior.
    return ok, actual, expected

def main():
    db=sqlite3.connect(':memory:',isolation_level=None)
    db.execute('CREATE TABLE checkpoint_open_gate(singleton, required)')
    keys=(None,0,1,2,'1',1.0,b'1')
    vals=(None,-1,0,1,2,'0','1',0.0,1.0,b'1')
    choices=list(itertools.product(keys,vals))
    modes=('checked','unchecked','activate')
    tests=allowed=mutant=0
    for size in range(3):
        for tup in itertools.product(choices,repeat=size):
            rows=list(tup)
            for mode in modes:
                want=oracle(rows,mode)
                ok, actual, expected=observed(db,rows,mode,READ)
                assert ok==want,(rows,mode,ok,want)
                assert actual==expected,(rows,mode,actual,expected)
                old,_,_=observed(db,rows,mode,LEGACY)
                mutant+=old and not want
                tests+=1;allowed+=want
    assert mutant>0
    print(json.dumps(dict(sqlite=sqlite3.sqlite_version,cases=tests,allowed=allowed,rejected=tests-allowed,legacy_false_admissions=mutant)))
if __name__=='__main__':main()
