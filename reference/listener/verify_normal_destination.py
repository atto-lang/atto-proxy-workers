"""Execute exact candidate destination SQL on a representative schema."""
import itertools, sqlite3, tempfile, re
from pathlib import Path
source=Path(__file__).with_name("worker_bridge.rs").read_text()
def sql(name):
    return re.search(r'const DEST_'+name+r':&str="([^"]+)";',source).group(1)
SCHEMA,ADVANCE,APPLY=(sql(name) for name in ("SCHEMA","ADVANCE","APPLY"))
def apply(db, key, digest, epoch, binding, commit, now, deadline, cap=3, budget=300, q=APPLY):
    with db:
        if db.execute(ADVANCE,(now,)).rowcount!=1 or now>=deadline: return False
        return db.execute(q,(key,digest,epoch,binding,commit,cap,budget)).rowcount==1
def matrix(q):
    db=sqlite3.connect(':memory:'); db.executescript(SCHEMA)
    failures=0; cases=0
    for old_e, new_e, same_payload, same_binding, committed, commit in itertools.product((1,2),(1,2,3),(False,True),(False,True),(0,1),(0,1)):
        with db:
            db.execute('DELETE FROM normal_effect'); db.execute('UPDATE normal_clock SET tick=0')
            db.execute('INSERT INTO normal_effect VALUES(?,?,?,?,?)',('a',b'x'*32,old_e,b'a'*56,committed))
        digest=b'x'*32 if same_payload else b'y'*32; binding=b'a'*56 if same_binding else b'b'*56
        ok=apply(db,'a',digest,new_e,binding,commit,1,3,q=q)
        want=same_payload and new_e>=old_e and (new_e>old_e or same_binding)
        expected=(new_e,binding,max(committed,commit)) if want else (old_e,b'a'*56,committed)
        if ok!=want or db.execute('SELECT epoch,binding,committed FROM normal_effect').fetchone()!=expected: failures+=1
        cases+=1
    db.close(); return cases,failures
cases,failures=matrix(APPLY); assert failures==0
mutants={
 'ignore_digest':APPLY.replace('normal_effect.digest=excluded.digest AND ',''),
 'ignore_epoch':APPLY.replace('excluded.epoch>=normal_effect.epoch AND ','').replace('excluded.epoch>normal_effect.epoch OR excluded.binding=normal_effect.binding','excluded.epoch!=normal_effect.epoch OR excluded.binding=normal_effect.binding'),
 'ignore_binding':APPLY.replace(' AND (excluded.epoch>normal_effect.epoch OR excluded.binding=normal_effect.binding)',''),
 'forget_commit':APPLY.replace('max(normal_effect.committed,excluded.committed)','excluded.committed')}
for name,q in mutants.items():
    n,violations=matrix(q);assert violations>0;print(name,violations)
checks=0
with tempfile.TemporaryDirectory() as tmp:
    path=Path(tmp)/'normal.db'; db=sqlite3.connect(path);db.executescript(SCHEMA)
    assert apply(db,'a',b'x'*32,1,b'a'*56,0,0,10,cap=1,budget=97);checks+=1
    assert apply(db,'a',b'x'*32,1,b'a'*56,1,1,10,cap=1,budget=97);checks+=1
    assert not apply(db,'b',b'x'*32,1,b'a'*56,1,1,10,cap=1,budget=97);checks+=1
    assert not apply(db,'a',b'x'*32,1,b'a'*56,1,10,10);checks+=1
    db.close();db=sqlite3.connect(path)
    assert not apply(db,'a',b'x'*32,1,b'a'*56,1,9,10);checks+=1
    assert apply(db,'a',b'x'*32,2,b'b'*56,0,10,20,cap=1,budget=97);checks+=1
    assert not apply(db,'a',b'x'*32,1,b'a'*56,1,10,20);checks+=1
    assert apply(db,'a',b'x'*32,2,b'b'*56,1,10,20,cap=1,budget=97);checks+=1
    assert db.execute('SELECT epoch,committed FROM normal_effect').fetchall()==[(2,1)];checks+=1
    assert not apply(db,'bb',b'x'*32,1,b'a'*56,1,10,20,cap=3,budget=194);checks+=1
    db.close()
print('SQLite',sqlite3.sqlite_version,'baseline matrix',cases,'boundary checks',checks,'controls',len(mutants))
